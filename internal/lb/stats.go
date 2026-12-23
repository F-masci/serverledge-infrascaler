package lb

import (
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

// RuntimeStats combines process totals with the balancer's live view.
// Neither the dashboard nor /monitoring depends on the IC observation cycle.
type RuntimeStats struct {
	lbstats.Traffic
	routing.LiveView
	Mode string
}

func Stats() RuntimeStats {
	stats := RuntimeStats{Traffic: lbstats.Counters.Snapshot()}
	activeBalancerMu.RLock()
	b := activeBalancer
	activeBalancerMu.RUnlock()
	if b != nil {
		stats.LiveView = b.Live()
		stats.Mode, _ = b.Mode()
	}
	return stats
}
