package lb

import (
	"sort"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/lb/routing"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

var (
	activeBalancerMu sync.RWMutex
	activeBalancer   routing.Balancer
)

func setActiveBalancer(b routing.Balancer) {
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
	tel := lbstats.RingTelemetry.SnapshotAll(false)

	stats := RuntimeStats{
		InvokeRequests:    lbstats.Counters.InvokeRequests.Load(),
		NonInvokeRequests: lbstats.Counters.NonInvokeRequests.Load(),
		CompletedRequests: lbstats.Counters.CompletedRequests.Load(),
		ColdStarts:        lbstats.Counters.ColdStarts.Load(),
		Rejections:        lbstats.Counters.Rejections.Load(),
		Fallbacks:         lbstats.Counters.Fallbacks.Load(),
		WakeTriggered:     lbstats.Counters.WakeTriggered.Load(),
		WakeTimeouts:      lbstats.Counters.WakeTimeouts.Load(),
		TargetsAdded:      lbstats.Counters.TargetsAdded.Load(),
		TargetsRemoved:    lbstats.Counters.TargetsRemoved.Load(),
	}

	activeBalancerMu.RLock()
	b := activeBalancer
	activeBalancerMu.RUnlock()

	ringMap := make(map[string]*RingSummary)

	if b != nil {
		for _, ring := range b.Rings() {
			ringMap[ring.ID] = &RingSummary{RingID: ring.ID, Arch: ring.Arch, Nodes: ring.Nodes, WakeEnabled: ring.WakeEnabled}
			stats.TotalNodes += ring.Nodes
		}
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
