// Package policy selects where to run an invocation. The scheduler consumes
// exactly one decision, possibly after a queue wait or an asynchronous cold start.
package policy

import (
	"errors"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/peer"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type Policy interface {
	Init()
	OnCompletion(fun *function.Function, executionReport *function.ExecutionReport)
	OnArrival(request *Request)
}

// New selects the configured scheduler.policy. Unknown values retain local scheduling.
func New(name string) Policy {
	switch name {
	case "cloudonly":
		return &CloudOnly{}
	case "edgecloud":
		return &EdgeCloud{}
	case "edgeonly":
		return &EdgeOnly{}
	case "default", "localonly":
		return &Local{}
	default:
		logging.L().Warn("unknown scheduling policy, using local scheduling", "policy", name)
		return &Local{}
	}
}

// Request carries the buffered reply channel and the two distinct queue
// intervals. The scheduler reads these fields only after receiving the decision.
type Request struct {
	*function.Request
	Reply            chan<- Decision
	queuedAt         time.Time
	QueueDuration    time.Duration
	ArrivalToDequeue time.Duration
}

type Action uint8

const (
	Drop Action = iota
	ExecuteLocal
	ExecuteRemote
)

type Decision struct {
	Action     Action
	Reason     worker.DropReason
	Container  *container.Container
	RemoteHost string
	RemoteArea string
	Warm       bool
}

func dropRequest(r *Request, reason worker.DropReason) {
	r.Reply <- Decision{Action: Drop, Reason: reason}
}

func execLocally(r *Request, c *container.Container, warm bool) {
	r.Reply <- Decision{Action: ExecuteLocal, Container: c, Warm: warm}
}

func handleOffload(r *Request, host, area string) {
	r.CanDoOffloading = false // the next server can't offload this request
	r.Reply <- Decision{Action: ExecuteRemote, RemoteHost: host, RemoteArea: area}
}

func handleCloudOffload(r *Request) {
	target, _ := peer.RemoteTarget()
	if target == nil {
		logging.L().Warn("no remote offloading target available; dropping request", "function", r.Fun.Name)
		dropRequest(r, worker.NoOffloadTarget)
	} else if target.IsLoadBalancer || r.Fun.SupportsArch(target.Arch) {
		handleOffload(r, target.APIUrl(), target.Area)
	} else {
		dropRequest(r, worker.UnsupportedArchitecture)
	}
}

// Forced requests skip idle and shared busy containers on both arrival and FIFO retry.
func (r *Request) acquire(onlyWarm bool) (*container.Container, bool, error) {
	if !r.ForceCold {
		return node.AcquireContainer(r.Fun, onlyWarm)
	}
	if onlyWarm {
		return nil, false, node.NoWarmFoundErr
	}
	if !node.AcquireResourcesForNewContainer(r.Fun, false) {
		return nil, false, node.OutOfResourcesErr
	}
	c, err := node.NewInvocationContainer(r.Request)
	return c, false, err
}

// tryLocal dispatches immediately on success. Each policy decides how to
// handle a failure (queue, forward, or drop).
func tryLocal(r *Request) (worker.DropReason, bool) {
	if !r.Fun.SupportsArch(node.LocalNode.Arch) {
		return worker.UnsupportedArchitecture, false
	}
	c, warm, err := r.acquire(false)
	if err == nil {
		execLocally(r, c, warm)
		return 0, true
	}
	if errors.Is(err, node.OutOfResourcesErr) {
		return worker.InsufficientResources, false
	}
	return worker.ContainerError, false
}
