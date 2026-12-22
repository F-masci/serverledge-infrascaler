package node

import (
	"sort"
	"sync/atomic"
)

type nodeRuntimeCounters struct {
	invocationsOK   atomic.Int64
	invocationsFail atomic.Int64
	warmStarts      atomic.Int64
	coldStarts      atomic.Int64
	drops           atomic.Int64
	offloads        atomic.Int64
}

var runtimeCounters nodeRuntimeCounters

// RecordInvocation updates live invocation and warm/cold start counters.
func RecordInvocation(warm bool, succeeded bool) {
	if succeeded {
		runtimeCounters.invocationsOK.Add(1)
	} else {
		runtimeCounters.invocationsFail.Add(1)
	}
	if warm {
		runtimeCounters.warmStarts.Add(1)
	} else {
		runtimeCounters.coldStarts.Add(1)
	}
}

// RecordDrop increments the dropped invocation counter.
func RecordDrop() {
	runtimeCounters.drops.Add(1)
}

// RecordOffload increments the offloaded invocation counter.
func RecordOffload() {
	runtimeCounters.offloads.Add(1)
}

// PoolSummary holds live busy/warm container counts for a single function pool.
type PoolSummary struct {
	Function string
	Busy     int
	Warm     int
}

// RuntimeStats is a thread-safe live snapshot of the worker node's resources, pools, and counters.
type RuntimeStats struct {
	Draining        bool
	InFlight        int64
	UsedCPUs        float64
	TotalCPUs       float64
	BusyMemMB       int64
	WarmMemMB       int64
	TotalMemMB      int64
	BusyContainers  int
	WarmContainers  int
	InvocationsOK   int64
	InvocationsFail int64
	WarmStarts      int64
	ColdStarts      int64
	Drops           int64
	Offloads        int64
	Pools           []PoolSummary
}

// Stats returns a thread-safe snapshot of the worker node's live state and execution counters.
func Stats() RuntimeStats {
	LocalResources.RLock()
	usedCPUs := LocalResources.usedCPUs
	totalCPUs := LocalResources.totalCPUs
	busyMem := LocalResources.busyPoolUsedMem
	warmMem := LocalResources.warmPoolUsedMem
	totalMem := LocalResources.totalMemory

	pools := make([]PoolSummary, 0, len(LocalResources.containerPools))
	busyTotal, warmTotal := 0, 0
	for fnName, pool := range LocalResources.containerPools {
		if pool == nil {
			continue
		}
		b, w := len(pool.busy), len(pool.idle)
		busyTotal += b
		warmTotal += w
		if b > 0 || w > 0 {
			pools = append(pools, PoolSummary{
				Function: fnName,
				Busy:     b,
				Warm:     w,
			})
		}
	}
	LocalResources.RUnlock()

	sort.Slice(pools, func(i, j int) bool { return pools[i].Function < pools[j].Function })

	return RuntimeStats{
		Draining:        IsDraining(),
		InFlight:        InFlightRequests(),
		UsedCPUs:        usedCPUs,
		TotalCPUs:       totalCPUs,
		BusyMemMB:       busyMem,
		WarmMemMB:       warmMem,
		TotalMemMB:      totalMem,
		BusyContainers:  busyTotal,
		WarmContainers:  warmTotal,
		InvocationsOK:   runtimeCounters.invocationsOK.Load(),
		InvocationsFail: runtimeCounters.invocationsFail.Load(),
		WarmStarts:      runtimeCounters.warmStarts.Load(),
		ColdStarts:      runtimeCounters.coldStarts.Load(),
		Drops:           runtimeCounters.drops.Load(),
		Offloads:        runtimeCounters.offloads.Load(),
		Pools:           pools,
	}
}
