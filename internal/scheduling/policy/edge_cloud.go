package policy

import (
	"github.com/serverledge-faas/serverledge/internal/function"
)

// EdgeCloud implements scheduler.policy=edgecloud. Every request first tries
// local execution on a compatible architecture, reusing a warm container or
// acquiring a cold one. Any failure, including a container creation error,
// routes to the configured cloud target if forwarding is allowed. Otherwise
// the request is dropped with the local failure reason.
//
// A cloud load balancer handles architecture selection itself. A direct
// worker must support the function. Missing and incompatible targets cause
// distinct drops. There is no FIFO, horizontal forwarding or retry after
// remote failure. Completions do not trigger scheduling.
type EdgeCloud struct{}

func (*EdgeCloud) Init()                                                      {}
func (*EdgeCloud) OnCompletion(*function.Function, *function.ExecutionReport) {}
func (*EdgeCloud) OnArrival(r *Request) {
	reason, ok := tryLocal(r)
	if ok {
		return
	}
	if r.CanDoOffloading {
		handleCloudOffload(r)
		return
	}
	dropRequest(r, reason)
}
