package node

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/power"
	"github.com/serverledge-faas/serverledge/internal/profiling"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type memoryReading struct {
	at    time.Time
	bytes uint64
}

type memoryTarget struct {
	id       container.ContainerID
	function string
	busy     bool
}

// Copy only identity and pool membership. Docker I/O must never hold the
// allocation lock or block a submit on the stats registry.
func memoryTargets() []memoryTarget {
	LocalResources.RLock()
	defer LocalResources.RUnlock()
	var targets []memoryTarget
	for name, pool := range LocalResources.containerPools {
		if pool == nil {
			continue
		}
		for _, c := range pool.busy {
			if c != nil {
				targets = append(targets, memoryTarget{c.ID, name, true})
			}
		}
		for _, c := range pool.idle {
			if c != nil {
				targets = append(targets, memoryTarget{c.ID, name, false})
			}
		}
	}
	return targets
}

type resourceSampler struct {
	interval      time.Duration
	limit, cursor int
	previous      profiling.NodeResourceSnapshot
	disk          *power.DiskSampler
	cache         map[memoryTarget]memoryReading
}

// SampleResources runs a single non-overlapping loop for the whole worker.
// A zero read limit permits cached experimental samples only.
func SampleResources(ctx context.Context, interval time.Duration, limit int) {
	if interval <= 0 {
		return
	}
	sampler := resourceSampler{interval: interval, limit: limit, disk: power.NewDiskSampler()}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		worker.Default.PublishUsage(sampler.sample(ctx))
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *resourceSampler) sample(ctx context.Context) *worker.ResourceUsage {
	host := profiling.ReadNodeUsage()
	u := &worker.ResourceUsage{
		SampledAt: host.ReadAt, Interval: s.interval,
		CPU: worker.CPUUsageBetween(s.previous, host), Memory: host.Memory,
		MemoryAvailable: host.MemoryAvailable && host.Memory.TotalBytes > 0 && host.Memory.AvailableBytes <= host.Memory.TotalBytes,
		Errors:          len(host.CollectionErrors),
	}
	if pm := power.Default(); pm != nil {
		pm.Update(power.SampleFromSnapshots(s.previous, host, s.disk))
	}
	s.previous = host
	load, err := worker.LoadAverage()
	if err == nil {
		u.LoadAverage = load
	} else {
		u.Errors++
	}
	targets := memoryTargets()
	if len(targets) > 0 {
		batch, cancel := context.WithTimeout(ctx, s.interval/2)
		s.samplePools(batch, targets, u)
		cancel()
	} else {
		s.cache = nil
	}
	u.CollectionTime = time.Since(host.ReadAt)
	return u
}

func (s *resourceSampler) samplePools(ctx context.Context, targets []memoryTarget, u *worker.ResourceUsage) {
	// Map iteration order varies. Rotate a stable list to give every live
	// container a turn even when the per-tick budget is exhausted.
	slices.SortFunc(targets, func(a, b memoryTarget) int { return strings.Compare(a.id, b.id) })
	next := make(map[memoryTarget]memoryReading, len(targets))
	u.Pools = make(map[string]worker.PoolMemory)
	start := s.cursor % len(targets)
	for i := range targets {
		idx := (start + i) % len(targets)
		target := targets[idx]
		reading := s.cache[target]
		maxAge := 2 * s.interval
		if existing, ok := runningMemoryMonitors.Load(target.id); ok {
			monitor := existing.(*containerMemoryMonitor)
			maxAge = max(maxAge, 2*monitor.interval)
			if v := monitor.latest.Load(); v != nil {
				reading = *v
			}
		} else if u.DockerReads < s.limit && ctx.Err() == nil {
			s.cursor = idx + 1
			u.DockerReads++
			var snapshot profiling.ResourceSnapshot
			var err error
			factory := container.GetFactory()
			if docker, ok := factory.(*container.DockerFactory); ok {
				snapshot, err = docker.ResourceSnapshotContext(ctx, target.id)
			} else if factory != nil {
				snapshot, err = factory.GetResourceSnapshot(target.id)
			}
			if err != nil || snapshot.MemoryUsageBytes == 0 {
				u.Errors++
				reading = memoryReading{}
			} else {
				reading = memoryReading{at: time.Now(), bytes: snapshot.MemoryUsageBytes}
			}
		}
		if time.Since(reading.at) > maxAge {
			reading = memoryReading{}
		}
		if !reading.at.IsZero() {
			next[target] = reading
		}
		pool := u.Pools[target.function]
		if target.busy {
			addMemory(&pool.Busy, reading)
			addMemory(&u.Containers.Busy, reading)
		} else {
			addMemory(&pool.Warm, reading)
			addMemory(&u.Containers.Warm, reading)
		}
		u.Pools[target.function] = pool
	}
	s.cache = next
}

func addMemory(m *worker.MemoryUsage, r memoryReading) {
	m.Containers++
	if r.at.IsZero() {
		return
	}
	m.Measured++
	m.Bytes += r.bytes
	if m.Oldest.IsZero() || r.at.Before(m.Oldest) {
		m.Oldest = r.at
	}
}
