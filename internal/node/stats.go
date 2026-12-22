package node

import "github.com/serverledge-faas/serverledge/internal/stats/worker"

// AllocationSnapshot reads only scalar values for the invocation hot path.
func AllocationSnapshot() worker.Resources {
	LocalResources.RLock()
	defer LocalResources.RUnlock()
	return allocationLocked()
}

func allocationLocked() worker.Resources {
	return worker.Resources{UsedCPUs: LocalResources.usedCPUs, TotalCPUs: LocalResources.totalCPUs,
		BusyMemMB: LocalResources.busyPoolUsedMem, WarmMemMB: LocalResources.warmPoolUsedMem, TotalMemMB: LocalResources.totalMemory}
}

// StatusSnapshot reads allocations and warm inventory under one non-recursive lock.
func StatusSnapshot() (worker.Resources, map[string]int) {
	// GetServerStatus now reads both allocations and warm pools under this single RLock.
	// THE ORDER IN WHICH THESE DATA IS GATHERED AND THE USE OF THE RLock and RUnlock ARE MEANT TO PREVENT A
	// DEADLOCK THAT WAS AFFECTING THIS PORTION OF THE CODE:
	// As stated in the docs: RLock locks rw for reading.
	// It should not be used for recursive read locking; a blocked Lock call excludes new readers from acquiring the lock.
	// Since AcquireWarmContainer uses a full Lock() on LocalResources, asking for a recursive lock here leads to a deadlock in high
	// concurrency scenarios. In fact, node.WarmStatus uses a RLock on Local resources, same as what used to do this function
	// in the very first lines. So it would ask for the lock a first time from GetServerStatus, and again for in WarmStatus.
	// If AcquireWarmContainer would ask for the Lock() after the first RLock here, but before the second RLock in WarmStatus
	// no one was able to actually use LocalResources anymore, neither for writing nor for reading, resulting in a deadlock.

	// With this order of execution, we are sure that the lock is never taken recursively, avoiding said deadlock.

	LocalResources.RLock()
	defer LocalResources.RUnlock()
	warm := make(map[string]int, len(LocalResources.containerPools))
	for name, pool := range LocalResources.containerPools {
		if pool != nil {
			warm[name] = len(pool.idle)
		}
	}
	return allocationLocked(), warm
}

// Stats returns a thread-safe snapshot of the worker node's live state and execution counters.
func Stats() worker.RuntimeStats {
	LocalResources.RLock()
	r := allocationLocked()
	pools := make([]worker.PoolSummary, 0, len(LocalResources.containerPools))
	for name, pool := range LocalResources.containerPools {
		if pool != nil {
			pools = append(pools, worker.PoolSummary{Function: name, Busy: len(pool.busy), Warm: len(pool.idle)})
		}
	}
	LocalResources.RUnlock()
	draining, active := AdmissionState()
	return worker.Default.Snapshot(r, pools, draining, active)
}

// AdmissionState reads the drain flag and active count under the same lock.
func AdmissionState() (bool, int64) {
	drainMu.Lock()
	defer drainMu.Unlock()
	return draining, inFlight
}
