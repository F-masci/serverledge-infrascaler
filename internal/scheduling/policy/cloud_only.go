package policy

import (
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// CloudOnly implements scheduler.policy=cloudonly. It never acquires local
// resources or queues requests. When forwarding is forbidden the decision
// is OffloadingDisabled. Otherwise it selects the configured cloud target.
// A missing target drops with NoOffloadTarget. A direct worker must support
// the function architecture, while a load balancer selects its own worker.
// Remote failures do not trigger a retry or local fallback. Completions
// have no effect on future decisions.
type CloudOnly struct{}

func (*CloudOnly) Init() {}

func (*CloudOnly) OnCompletion(*function.Function, *function.ExecutionReport) {}

func (p *CloudOnly) OnArrival(r *Request) {
	if r.CanDoOffloading {
		handleCloudOffload(r) // This will also check for architecture compatibility
	} else {
		dropRequest(r, worker.OffloadingDisabled)
	}
}
