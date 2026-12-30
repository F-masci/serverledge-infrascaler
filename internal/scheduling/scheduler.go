package scheduling

import (
	"fmt"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/scheduling/forwarding"
	"github.com/serverledge-faas/serverledge/internal/scheduling/policy"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	"github.com/serverledge-faas/serverledge/internal/telemetry"

	"go.opentelemetry.io/otel/trace"
)

var requests chan *policy.Request
var completions chan *completionNotification

func Run(p policy.Policy) {
	requests = make(chan *policy.Request, 500)
	completions = make(chan *completionNotification, 500)

	node.LocalResources.Lock()
	node.LocalResources.Init()
	node.LocalResources.Unlock()
	logging.L().Info("initialized local resources", "resources", node.LocalResources.String())

	container.InitDockerContainerFactory()

	//janitor periodically remove expired warm container
	node.GetJanitorInstance()

	// initialize scheduling policy
	p.Init()

	logging.L().Info("scheduler started")

	var r *policy.Request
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
	reply := make(chan policy.Decision, 1)
	pending := &policy.Request{Request: r, Reply: reply}
	worker.Default.RecordSubmission(r.Fun.Name, async)
	requests <- pending

	if !async && telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling start")
	}
	// wait on channel for scheduling action
	decision, ok := <-reply
	if !ok {
		return nil, fmt.Errorf("could not schedule the request")
	}
	if !async && telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling complete")
	}

	switch decision.Action {
	case policy.Drop:
		worker.Default.RecordDrop(r.Fun.Name, async, decision.Reason, time.Since(r.Arrival))
		return nil, node.OutOfResourcesErr
	case policy.ExecuteRemote:
		worker.Default.RecordOffloadTo(r.Fun.Name, decision.RemoteArea)
		report, err := forwarding.Send(r, decision.RemoteHost, async)
		worker.Default.RecordOffloadResult(r.Fun.Name, async, err != nil, time.Since(r.Arrival))
		if err != nil {
			logging.L().Warn("request forwarding failed", "req_id", r.Id(), "function", r.Fun.Name, "target", decision.RemoteHost, "async", async, "err", err)
			if !async {
				return &function.ExecutionReport{}, err
			}
		}
		return report, err
	case policy.ExecuteLocal:
		worker.Default.RecordLocalDecision(r.Fun.Name, decision.Warm)
		req := &scheduledRequest{
			Request:         r,
			ExecutionReport: &function.ExecutionReport{QueueingTime: pending.ArrivalToDequeue.Seconds()},
			dispatchedAt:    time.Now(),
			timing:          worker.LocalTiming{Queue: pending.QueueDuration},
		}
		err := Execute(decision.Container, req, decision.Warm)
		worker.Default.RecordExecution(worker.Execution{
			Area: node.LocalNode.Area, Function: r.Fun.Name,
			Profile: req.ResourceProfile, ConfiguredCPUs: r.Fun.CPUDemand,
			Warm: decision.Warm, Success: err == nil, Async: async, Timing: req.timing, SLOTargetS: r.Fun.SLOTargetS,
			Duration: req.Duration, InitTime: req.InitTime, OutputBytes: len(req.Result),
		})
		return req.ExecutionReport, err
	default:
		return nil, fmt.Errorf("unknown scheduling action: %d", decision.Action)
	}
}
