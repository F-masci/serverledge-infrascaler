package node

import (
	"errors"
	"math"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type ContainerPool struct {
	// for better efficiently we now use slices here instead of linked lists
	busy []*container.Container
	idle []*container.Container
	// Failed removals retain their RAM reservation but cannot serve requests.
	pendingRemoval map[*container.Container]int64
}

var NoWarmFoundErr = errors.New("no warm container is available")

// GetContainerPool retrieves (or creates) the container pool for a function.
func GetContainerPool(f *function.Function) *ContainerPool {
	if fp, ok := LocalResources.containerPools[f.Name]; ok {
		return fp
	}

	fp := newContainerPool()
	LocalResources.containerPools[f.Name] = fp
	return fp
}

func (fp *ContainerPool) popIdleContainer() (*container.Container, bool) {
	n := len(fp.idle)
	if n == 0 {
		return nil, false
	}
	// LIFO (maybe better for cache locality)
	c := fp.idle[n-1]

	fp.idle[n-1] = nil      // to favor garbage collection
	fp.idle = fp.idle[:n-1] // pop the slice

	return c, true
}

func (fp *ContainerPool) getReusableContainer(maxConcurrency int16) (*container.Container, bool) {
	for _, elem := range fp.busy {
		c := elem
		if !c.SingleUse && c.RequestsCount < maxConcurrency {
			return c, true
		}
	}

	return nil, false
}

func newContainerPool() *ContainerPool {
	return &ContainerPool{
		busy: make([]*container.Container, 0, 10),
		idle: make([]*container.Container, 0, 10),
	}
}

func acquireNewMemory(mem int64, forWarmPool bool) bool {
	if LocalResources.AvailableMemory() < mem {
		return false
	}

	if LocalResources.FreeMemory() < mem {
		ok, err := dismissContainer(mem - LocalResources.FreeMemory())
		if err != nil || !ok {
			return false
		}
	}

	if forWarmPool {
		LocalResources.warmPoolUsedMem += mem
	} else {
		LocalResources.busyPoolUsedMem += mem
	}

	return true
}

// acquireWarmContainer acquires a warm container for a given function (if any).
// A warm container is in running/paused state and has already been initialized
// with the function code.
// The function returns an error if either:
// (i) the warm container does not exist
// (ii) there are not enough resources to start the container
func acquireWarmContainer(f *function.Function) (*container.Container, error) {
	LocalResources.Lock()
	defer LocalResources.Unlock()

	fp := GetContainerPool(f)

	if f.MaxConcurrency > 1 {
		// 1. try to reuse a running container
		c, found := fp.getReusableContainer(f.MaxConcurrency)
		if found {
			worker.Default.RecordReuse(f.Name, &c.Lifecycle, time.Now())
			c.RequestsCount += 1
			logging.L().Debug("reusing busy container", "container_id", c.ID, "function", f.Name)
			return c, nil
		}
	}

	// Check capacity before removing an idle container from its pool.
	if len(fp.idle) == 0 {
		return nil, NoWarmFoundErr
	}
	if LocalResources.AvailableCPUs() < f.CPUDemand {
		return nil, OutOfResourcesErr
	}
	c, _ := fp.popIdleContainer()
	LocalResources.busyPoolUsedMem += f.MemoryMB
	LocalResources.warmPoolUsedMem -= f.MemoryMB
	LocalResources.usedCPUs += f.CPUDemand

	// add container to the busy pool
	worker.Default.RecordReuse(f.Name, &c.Lifecycle, time.Now())
	c.RequestsCount = 1
	fp.busy = append(fp.busy, c)

	logging.L().Debug("acquired warm container", "container_id", c.ID, "function", f.Name, "resources", LocalResources.String())
	return c, nil
}

func AcquireContainer(f *function.Function, onlyIfWarm bool) (*container.Container, bool, error) {
	c, err := acquireWarmContainer(f)
	if err == nil {
		return c, true, nil
	} else if !errors.Is(err, NoWarmFoundErr) {
		return nil, true, err
	}

	if onlyIfWarm {
		return nil, false, NoWarmFoundErr
	}

	// Cold start required
	if !AcquireResourcesForNewContainer(f, false) {
		return nil, false, OutOfResourcesErr
	}
	c, err = NewContainerWithAcquiredResources(f, false, false)
	return c, false, err
}

func HandleCompletion(cont *container.Container, f *function.Function) {
	// Forced containers are exclusive. Keep their reservation until Docker
	// finishes teardown, without blocking unrelated acquisitions on the pool lock.
	removed := false
	if cont.SingleUse {
		err := destroyContainerWithLifecycle(cont, f.Name, worker.ForcedCold, f.MemoryMB)
		removed = err == nil
		if err != nil {
			logging.L().Warn("cold container cleanup deferred to janitor", "container_id", cont.ID, "err", err)
		}
	}
	LocalResources.Lock()
	defer LocalResources.Unlock()

	cont.RequestsCount--
	if cont.RequestsCount == 0 {
		// The last request finished. Remove the container from the busy pool.
		fp := GetContainerPool(f)
		// Search the container index in the slice
		idx := -1
		for i, c := range fp.busy {
			if c == cont { // with slices, we can compare pointers
				idx = i
				break
			}
		}

		if idx == -1 {
			logging.L().Warn("failed to release container; not found in busy pool", "container_id", cont.ID, "function", f.Name)
			return
		}

		// swap then pop from the slice. This way we don't have to
		lastIdx := len(fp.busy) - 1
		fp.busy[idx] = fp.busy[lastIdx] // swap between last element and the one we want to delete
		fp.busy[lastIdx] = nil          // nil to favor garbage collection
		fp.busy = fp.busy[:lastIdx]     // pop the slice

		LocalResources.usedCPUs -= f.CPUDemand
		if cont.SingleUse && !removed {
			if fp.pendingRemoval == nil {
				fp.pendingRemoval = make(map[*container.Container]int64)
			}
			fp.pendingRemoval[cont] = f.MemoryMB
			return
		}
		LocalResources.busyPoolUsedMem -= f.MemoryMB
		if removed {
			return
		}
		// finally, we add the container to the idle pool
		d := time.Duration(config.GetInt(config.CONTAINER_EXPIRATION_TIME, 600)) * time.Second
		now := time.Now()
		cont.Lifecycle.Idle(now)
		cont.ExpirationTime = now.Add(d).UnixNano()
		fp.idle = append(fp.idle, cont)

		LocalResources.warmPoolUsedMem += f.MemoryMB
	}
}

func AcquireResourcesForNewContainer(fun *function.Function, forWarmPool bool) bool {
	LocalResources.Lock()
	defer LocalResources.Unlock()

	if fun.CPUDemand <= 0 || math.IsNaN(fun.CPUDemand) || math.IsInf(fun.CPUDemand, 0) || fun.MemoryMB < 1 {
		return false
	}
	if LocalResources.AvailableCPUs() < fun.CPUDemand {
		return false
	}
	ok := acquireNewMemory(fun.MemoryMB, forWarmPool)
	if !ok {
		return false
	}

	if !forWarmPool {
		LocalResources.usedCPUs += fun.CPUDemand
	}
	return true
}

// NewContainerWithAcquiredResources spawns a new container for the given
// function, assuming that the required CPU and memory resources have been
// already been acquired.
func NewContainerWithAcquiredResources(fun *function.Function, startAsIdle bool, forceImagePull bool) (*container.Container, error) {
	return newReservedContainer(fun, startAsIdle, forceImagePull, false)
}

// NewInvocationContainer consumes the CPU and memory already reserved by the scheduler.
func NewInvocationContainer(req *function.Request) (*container.Container, error) {
	return newReservedContainer(req.Fun, false, false, req.ForceCold)
}

func newReservedContainer(fun *function.Function, startAsIdle, forceImagePull, singleUse bool) (*container.Container, error) {
	started := time.Now()
	cont, err := container.CreateContainer(fun, forceImagePull, startAsIdle)
	life := worker.Default.RecordCreation(fun.Name, startAsIdle, started, time.Now(), err == nil)

	if err != nil {
		logging.L().Error("failed container creation", "function", fun.Name, "err", err)
	}

	LocalResources.Lock()
	defer LocalResources.Unlock()
	if err != nil {
		// Undo the same reservation made by AcquireResourcesForNewContainer.
		if startAsIdle {
			LocalResources.warmPoolUsedMem -= fun.MemoryMB
		} else {
			LocalResources.busyPoolUsedMem -= fun.MemoryMB
			LocalResources.usedCPUs -= fun.CPUDemand
		}
		return nil, err
	}

	cont.SingleUse = singleUse
	cont.Lifecycle = life
	fp := GetContainerPool(fun)
	if startAsIdle {
		d := time.Duration(config.GetInt(config.CONTAINER_EXPIRATION_TIME, 600)) * time.Second
		cont.ExpirationTime = time.Now().Add(d).UnixNano()
		fp.idle = append(fp.idle, cont)
	} else {
		cont.RequestsCount = 1
		fp.busy = append(fp.busy, cont) // We immediately mark it as busy
	}

	logContainerCreated(cont, fun, startAsIdle)
	return cont, nil
}

func NewContainerWithAcquiredResourcesAsync(req *function.Request, okCallback func(cont *container.Container), errCallback func(e error)) {
	go func() {
		cont, err := NewInvocationContainer(req)
		if err != nil {
			// Notify only after releasing the reservation and its lock.
			errCallback(err)
			return
		}
		okCallback(cont)
	}()
}

type itemToDismiss struct {
	cont   *container.Container
	pool   *ContainerPool
	memory int64
}

// removeContainerFromIdle removes a specific container from the idle pool.
func (fp *ContainerPool) removeContainerFromIdle(target *container.Container) bool {
	for i, c := range fp.idle {
		if c == target { // pointer comparison
			// swap with the last element
			lastIdx := len(fp.idle) - 1
			fp.idle[i] = fp.idle[lastIdx]

			fp.idle[lastIdx] = nil // for better garbage collection we delete the last element content before slicing

			fp.idle = fp.idle[:lastIdx]
			return true
		}
	}
	return false
}

// dismissContainer attempts to free memory by dismissing idle containers.
// It works in 2 phases: research (collect candidates) and cleanup (destroy them).
// Containers are actually cleaned only if they free enough memory for the new function/container
func dismissContainer(requiredMemoryMB int64) (bool, error) {
	logging.L().Debug("trying to evict idle containers", "required_mb", requiredMemoryMB)
	var cleanedMB int64 = 0
	var containerToDismiss []itemToDismiss

	// Phase 1: Research
	// We iterate through all pools to find idle containers to (potentially) remove.
	for _, funPool := range LocalResources.containerPools {

		if len(funPool.idle) > 0 {
			for _, cont := range funPool.idle {
				memory, err := container.GetMemoryMB(cont.ID)
				if err != nil || memory <= 0 {
					logging.L().Warn("cannot read memory for idle container", "container_id", cont.ID, "err", err)
					continue
				}

				// We collect the pointer to the container and the pool reference
				containerToDismiss = append(containerToDismiss,
					itemToDismiss{cont: cont, pool: funPool, memory: memory})

				cleanedMB += memory
				if cleanedMB >= requiredMemoryMB {
					goto cleanup
				}
			}
		}
	}

cleanup: // Phase 2: Cleanup
	if cleanedMB >= requiredMemoryMB { // if we'd actually free enough memory we do it, otherwise there's no point
		for _, item := range containerToDismiss {
			// Keep pool membership and RAM reserved until destruction succeeds.
			if err := destroyContainerWithLifecycle(item.cont, containerPoolFunctionName(item.pool), worker.MemoryPressure, item.memory); err != nil {
				return false, err
			}
			item.pool.removeContainerFromIdle(item.cont)
			LocalResources.warmPoolUsedMem -= item.memory
		}
	} else {
		logging.L().Debug("not enough idle containers to free required memory", "required_mb", requiredMemoryMB, "available_mb", cleanedMB)
		return false, errors.New("not enough containers to free up memory")

	}
	return true, nil
}

// Retry failed single-use removals under the pool lock, like expired containers.
func (fp *ContainerPool) retryRemovals(name string) {
	for c, memory := range fp.pendingRemoval {
		if err := destroyContainerWithLifecycle(c, name, worker.ForcedCold, memory); err == nil {
			LocalResources.busyPoolUsedMem -= memory
			delete(fp.pendingRemoval, c)
		}
	}
}

// DeleteExpiredContainer is called by the container cleaner
// Deletes expired warm container
func DeleteExpiredContainer() {
	now := time.Now().UnixNano()

	LocalResources.Lock()
	defer LocalResources.Unlock()

	for name, pool := range LocalResources.containerPools {
		pool.retryRemovals(name)
		// Index to track the position of kept elements
		// Basically, since we now have slices, we want to avoid modifying the slice length while we're iterating
		// over it. So, we keep track of the element (containers) we want to keep, then we move them to the front of
		// the slice, and finally we cut the slice.
		// E.g.: if we have 8 containers, but 3 of them are expired, we cycle over the 8 containers, we put the 5 we need
		// to keep from the index 0 to 4, and then we cut the slice after the fifth element.
		// Finally, we "nil-out" the last 3 elements (in this example), to favor garbage collection.
		kept := 0

		for _, warm := range pool.idle {
			if now > warm.ExpirationTime {
				memory, err := container.GetMemoryMB(warm.ID)
				if err == nil && memory > 0 {
					err = destroyContainerWithLifecycle(warm, containerPoolFunctionName(pool), worker.Expired, memory)
					if err == nil {
						LocalResources.warmPoolUsedMem -= memory
						continue
					}
				}
				logging.L().Warn("keeping expired container after cleanup failure", "container_id", warm.ID, "memory_mb", memory, "err", err)
			}

			// Failed cleanup retains both the container and its RAM reservation.
			pool.idle[kept] = warm
			kept++
		}

		// finally, we set as nil the references to the containers we deleted
		for i := kept; i < len(pool.idle); i++ {
			pool.idle[i] = nil
		}

		// Reslice to the new length
		pool.idle = pool.idle[:kept]
	}
}

// ShutdownWarmContainersFor destroys warm containers of a given function
// Actual termination happens asynchronously.
func ShutdownWarmContainersFor(f *function.Function) {
	logging.L().Info("shutting down warm containers for function", "function", f.Name)
	LocalResources.Lock()
	defer LocalResources.Unlock()

	fp, ok := LocalResources.containerPools[f.Name]
	if !ok {
		return
	}

	containersToDelete := make([]*container.Container, 0, len(fp.idle)) // we already know how long it'll need to be, so no need for reallocation

	// Iterate over the idle slice directly
	for i, warmed := range fp.idle {
		logging.L().Debug("removing warm container", "container_id", warmed.ID, "function", f.Name)

		memory, _ := container.GetMemoryMB(warmed.ID)
		LocalResources.warmPoolUsedMem -= memory
		containersToDelete = append(containersToDelete, warmed)
		fp.idle[i] = nil
	}

	// clear the slice
	fp.idle = fp.idle[:0]

	go func(containers []*container.Container) {
		for _, cont := range containers {
			contID := cont.ID
			// No need to update available resources here
			if err := destroyContainerWithLifecycle(cont, f.Name, worker.FunctionShutdown, 0); err != nil {
				logging.L().Warn("error deleting container", "container_id", contID, "err", err)
			} else {
				logging.L().Debug("deleted container", "container_id", contID)
			}
		}
	}(containersToDelete)
}

// ShutdownAllContainers destroys all container (usually on termination)
func ShutdownAllContainers() {
	logging.L().Info("shutting down all containers")
	LocalResources.Lock()
	defer LocalResources.Unlock()

	for name, pool := range LocalResources.containerPools {
		pool.retryRemovals(name)
		for i, warmed := range pool.idle {
			logging.L().Debug("removing warm container", "container_id", warmed.ID)

			err := destroyContainerWithLifecycle(warmed, containerPoolFunctionName(pool), worker.NodeShutdown, 0)
			if err != nil {
				logging.L().Warn("error destroying warm container", "container_id", warmed.ID, "err", err)
			}

			// nil to help garbage collection
			pool.idle[i] = nil
		}
		// Reset the idle slice
		pool.idle = pool.idle[:0]

		// now we do the same but for busy containers
		for i, busyCont := range pool.busy {
			logging.L().Debug("removing busy container", "container_id", busyCont.ID)

			err := destroyContainerWithLifecycle(busyCont, containerPoolFunctionName(pool), worker.NodeShutdown, 0)
			if err != nil {
				logging.L().Warn("failed to destroy busy container", "container_id", busyCont.ID, "err", err)
				continue
			}

			pool.busy[i] = nil
		}
		// Reset the busy slice capacity
		pool.busy = pool.busy[:0]
	}

	// NOTE: these values are not expected to be used again (we are shutting down the node)
	LocalResources.usedCPUs = 0
	LocalResources.busyPoolUsedMem = 0
	LocalResources.warmPoolUsedMem = 0

}

func PrewarmInstances(f *function.Function, count int64, forcePull bool) (int64, error) {
	worker.Default.RecordPrewarm(f.Name, count)
	var spawned int64 = 0
	for spawned < count {
		if !AcquireResourcesForNewContainer(f, true) {
			//log.Printf("Not enough resources for the new container.\n")
			return spawned, OutOfResourcesErr
		}

		_, err := NewContainerWithAcquiredResources(f, true, forcePull)
		if err != nil {
			logging.L().Warn("prespawning failed", "function", f.Name, "err", err)
			return spawned, err
		}
		spawned += 1
		forcePull = false // not needed more than once
	}

	return spawned, nil
}
