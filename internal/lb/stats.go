package lb

import (
	"sort"
	"sync"
	"sync/atomic"

	"github.com/labstack/echo/v4/middleware"
)

type lbRuntimeCounters struct {
	invokeRequests    atomic.Int64
	nonInvokeRequests atomic.Int64
	completedRequests atomic.Int64
	coldStarts        atomic.Int64
	rejections        atomic.Int64
	fallbacks         atomic.Int64
	wakeTriggered     atomic.Int64
	wakeTimeouts      atomic.Int64
	targetsAdded      atomic.Int64
	targetsRemoved    atomic.Int64
}

var (
	lbCounters lbRuntimeCounters

	activeBalancerMu sync.RWMutex
	activeBalancer   middleware.ProxyBalancer
)

func setActiveBalancer(b middleware.ProxyBalancer) {
	activeBalancerMu.Lock()
	activeBalancer = b
	activeBalancerMu.Unlock()
}

// RingSummary captures the live node count and current telemetry window of a single LB ring.
type RingSummary struct {
	RingID      string
	Arch        string
	Nodes       int
	InFlight    int64
	Arrivals    int64
	Rejections  int64
	ColdRate    float64
	WakeEnabled bool
}

// RuntimeStats is a point-in-time snapshot of the Load Balancer's routing state and traffic counters.
type RuntimeStats struct {
	TotalNodes        int
	TotalInFlight     int64
	InvokeRequests    int64
	NonInvokeRequests int64
	CompletedRequests int64
	ColdStarts        int64
	Rejections        int64
	Fallbacks         int64
	WakeTriggered     int64
	WakeTimeouts      int64
	TargetsAdded      int64
	TargetsRemoved    int64
	Rings             []RingSummary
}

// Stats returns a thread-safe live snapshot of the Load Balancer's active rings and counters.
func Stats() RuntimeStats {
	tel := RingTelemetry.SnapshotAll(false)

	stats := RuntimeStats{
		InvokeRequests:    lbCounters.invokeRequests.Load(),
		NonInvokeRequests: lbCounters.nonInvokeRequests.Load(),
		CompletedRequests: lbCounters.completedRequests.Load(),
		ColdStarts:        lbCounters.coldStarts.Load(),
		Rejections:        lbCounters.rejections.Load(),
		Fallbacks:         lbCounters.fallbacks.Load(),
		WakeTriggered:     lbCounters.wakeTriggered.Load(),
		WakeTimeouts:      lbCounters.wakeTimeouts.Load(),
		TargetsAdded:      lbCounters.targetsAdded.Load(),
		TargetsRemoved:    lbCounters.targetsRemoved.Load(),
	}

	activeBalancerMu.RLock()
	b := activeBalancer
	activeBalancerMu.RUnlock()

	ringMap := make(map[string]*RingSummary)

	switch bal := b.(type) {
	case *GeneralLoadBalancer:
		bal.mu.Lock()
		for tag, ring := range bal.rings {
			size := 0
			if ring != nil {
				size = ring.Size()
			}
			ringMap[tag] = &RingSummary{
				RingID:      tag,
				Arch:        bal.tagToArch[tag],
				Nodes:       size,
				WakeEnabled: bal.wakeHolder != nil && bal.wakeHolder.IsWakeable(tag),
			}
			stats.TotalNodes += size
		}
		bal.mu.Unlock()
	case *ArchitectureUnawareBalancer:
		bal.mu.Lock()
		size := 0
		if bal.hashRing != nil {
			size = bal.hashRing.Size()
		}
		ringMap["all"] = &RingSummary{
			RingID: "all",
			Nodes:  size,
		}
		stats.TotalNodes = size
		bal.mu.Unlock()
	}

	for ringID, snap := range tel.Rings {
		rs, ok := ringMap[ringID]
		if !ok {
			rs = &RingSummary{RingID: ringID}
			ringMap[ringID] = rs
		}
		rs.InFlight = snap.BacklogCount
		rs.Arrivals = snap.RecentArrivals
		rs.Rejections = snap.IntervalRejections
		rs.ColdRate = snap.IntervalColdStartRate
		stats.TotalInFlight += snap.BacklogCount
	}

	names := make([]string, 0, len(ringMap))
	for name := range ringMap {
		names = append(names, name)
	}
	sort.Strings(names)
	stats.Rings = make([]RingSummary, 0, len(names))
	for _, name := range names {
		stats.Rings = append(stats.Rings, *ringMap[name])
	}

	return stats
}
