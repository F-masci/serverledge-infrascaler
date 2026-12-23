package scheduling

import (
	"fmt"
	"net/http"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/peer"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	"github.com/serverledge-faas/serverledge/internal/telemetry"

	"go.opentelemetry.io/otel/trace"
)

var requests chan *scheduledRequest
var completions chan *completionNotification

var offloadingClient *http.Client

func Run(p Policy) {
	requests = make(chan *scheduledRequest, 500)
	completions = make(chan *completionNotification, 500)

	node.LocalResources.Init()
	logging.L().Info("initialized local resources", "resources", node.LocalResources.String())

	container.InitDockerContainerFactory()

	//janitor periodically remove expired warm container
	node.GetJanitorInstance()

	tr := &http.Transport{
		MaxIdleConns:        2500,
		MaxIdleConnsPerHost: 2500,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     30 * time.Minute,
	}
	offloadingClient = &http.Client{Transport: tr}

	// initialize scheduling policy
	p.Init()

	logging.L().Info("scheduler started")

	var r *scheduledRequest
	var c *completionNotification
	for {
		select {
		case r = <-requests: // receive request
			go p.OnArrival(r)
		case c = <-completions:
			f, found := function.GetFunction(c.funcName)
			if !found {
				logging.L().Warn("completion received for unknown function", "function", c.funcName)
				continue
			}
			// Resource release (node.HandleCompletion) already ran synchronously in Execute
			// before notifying completions, so HTTP response headers see updated free resources.
			p.OnCompletion(f, &c.report)
		}
	}

}

// SubmitRequest submits a newly arrived request for scheduling and execution
func SubmitRequest(r *function.Request) (*function.ExecutionReport, error) {
	return submit(r, false)
}

// SubmitAsyncRequest submits a newly arrived async request for scheduling and execution
func SubmitAsyncRequest(r *function.Request) {
	report, err := submit(r, true)
	if err != nil {
		publishAsyncResponse(r.Id(), function.Response{Success: false})
	} else if report != nil {
		publishAsyncResponse(r.Id(), function.Response{Success: true, ExecutionReport: *report})
	}
}

// submit executes the scheduling decision. For async remote offloads it returns
// (nil, nil) because the remote worker publishes the async response.
func submit(r *function.Request, async bool) (*function.ExecutionReport, error) {
	req := &scheduledRequest{
		Request:         r,
		ExecutionReport: &function.ExecutionReport{},
		decisionChannel: make(chan schedDecision, 1),
	}
	worker.Default.RecordSubmission(async)
	requests <- req

	if !async && telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling start")
	}
	// wait on channel for scheduling action
	decision, ok := <-req.decisionChannel
	if !ok {
		return nil, fmt.Errorf("could not schedule the request")
	}
	if !async && telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling complete")
	}

	switch decision.action {
	case DROP:
		worker.Default.RecordDrop(r.Fun.Name, async, decision.reason, time.Since(r.Arrival))
		return nil, node.OutOfResourcesErr
	case EXEC_REMOTE:
		worker.Default.RecordOffload()
		var err error
		if async {
			err = OffloadAsync(r, decision.remoteHost)
		} else {
			err = Offload(req, decision.remoteHost)
		}
		worker.Default.RecordOffloadResult(r.Fun.Name, async, err != nil, time.Since(r.Arrival))
		if async {
			return nil, err
		}
		return req.ExecutionReport, err
	case EXEC_LOCAL:
		worker.Default.RecordLocalDecision()
		req.dispatchedAt = time.Now()
		err := Execute(decision.cont, req, decision.useWarm)
		worker.Default.RecordExecution(worker.Execution{
			Area: node.LocalNode.Area, Function: r.Fun.Name,
			Warm: decision.useWarm, Success: err == nil, Async: async, Timing: req.timing, SLOTargetS: r.Fun.SLOTargetS,
			Duration: req.Duration, InitTime: req.InitTime, OutputBytes: len(req.Result),
		})
		return req.ExecutionReport, err
	default:
		return nil, fmt.Errorf("unknown scheduling action: %d", decision.action)
	}
}

func dropRequest(r *scheduledRequest, reason worker.DropReason) {
	r.decisionChannel <- schedDecision{action: DROP, reason: reason}
}

func execLocally(r *scheduledRequest, c *container.Container, warmStart bool) {
	decision := schedDecision{action: EXEC_LOCAL, cont: c, useWarm: warmStart}
	r.decisionChannel <- decision
}

func handleOffload(r *scheduledRequest, serverHost string) {
	r.CanDoOffloading = false // the next server can't offload this request
	r.decisionChannel <- schedDecision{
		action:     EXEC_REMOTE,
		cont:       nil,
		remoteHost: serverHost,
	}
}

func handleCloudOffload(r *scheduledRequest) {
	offloadingTarget, _ := peer.RemoteTarget()
	if offloadingTarget == nil {
		logging.L().Warn("no remote offloading target available; dropping request", "function", r.Fun.Name)
		dropRequest(r, worker.NoOffloadTarget)
		// TODO check if this is a correct assumption to make
	} else if offloadingTarget.IsLoadBalancer || r.Fun.SupportsArch(offloadingTarget.Arch) {
		handleOffload(r, offloadingTarget.APIUrl())
	} else {
		dropRequest(r, worker.UnsupportedArchitecture)
	}
}
