package scheduling

import (
	"fmt"
	"net/http"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/metrics"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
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

			if metrics.Enabled && !c.failed {
				metrics.AddCompletedInvocation(c.funcName, !c.report.IsWarmStart)
				if !c.offloaded {
					metrics.AddFunctionDurationValue(c.funcName, c.report.Duration)
					if !c.report.IsWarmStart {
						metrics.AddFunctionInitTimeValue(c.funcName, c.report.InitTime)
					}
				}
				outputSize := len(c.report.Result)
				metrics.AddFunctionOutputSizeValue(c.funcName, float64(outputSize))
			}
		}
	}

}

// SubmitRequest submits a newly arrived request for scheduling and execution
func SubmitRequest(r *function.Request) (*function.ExecutionReport, error) {
	schedRequest := scheduledRequest{
		Request:         r,
		ExecutionReport: &function.ExecutionReport{},
		decisionChannel: make(chan schedDecision, 1)}
	requests <- &schedRequest

	if telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling start")
	}

	// wait on channel for scheduling action
	schedDecision, ok := <-schedRequest.decisionChannel
	if !ok {
		return nil, fmt.Errorf("could not schedule the request")
	}
	//log.Printf("[%s] Scheduling decision: %v", r, schedDecision)

	if telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling complete")
	}

	if schedDecision.action == DROP {
		//log.Printf("[%s] Dropping request", r)
		node.RecordDrop()
		return nil, node.OutOfResourcesErr
	} else if schedDecision.action == EXEC_REMOTE {
		//log.Printf("Offloading request")
		node.RecordOffload()
		err := Offload(&schedRequest, schedDecision.remoteHost)
		return schedRequest.ExecutionReport, err
	} else {
		err := Execute(schedDecision.cont, &schedRequest, schedDecision.useWarm)
		node.RecordInvocation(schedDecision.useWarm, err == nil)
		return schedRequest.ExecutionReport, err
	}
}

// SubmitAsyncRequest submits a newly arrived async request for scheduling and execution
func SubmitAsyncRequest(r *function.Request) {
	schedRequest := scheduledRequest{
		Request:         r,
		ExecutionReport: &function.ExecutionReport{},
		decisionChannel: make(chan schedDecision, 1)}
	requests <- &schedRequest // send async request

	// wait on channel for scheduling action
	schedDecision, ok := <-schedRequest.decisionChannel
	if !ok {
		publishAsyncResponse(r.Id(), function.Response{Success: false})
		return
	}

	var err error
	if schedDecision.action == DROP {
		publishAsyncResponse(r.Id(), function.Response{Success: false})
	} else if schedDecision.action == EXEC_REMOTE {
		//log.Printf("Offloading request\n")
		err = OffloadAsync(r, schedDecision.remoteHost)
		if err != nil {
			publishAsyncResponse(r.Id(), function.Response{Success: false})
		}
	} else {
		err = Execute(schedDecision.cont, &schedRequest, schedDecision.useWarm)
		if err != nil {
			publishAsyncResponse(r.Id(), function.Response{Success: false})
			return
		}
		publishAsyncResponse(r.Id(), function.Response{Success: true, ExecutionReport: *schedRequest.ExecutionReport})
	}
}

func dropRequest(r *scheduledRequest) {
	r.decisionChannel <- schedDecision{action: DROP}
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
	offloadingTarget := registration.GetRemoteOffloadingTarget()
	if offloadingTarget == nil {
		logging.L().Warn("no remote offloading target available; dropping request", "function", r.Fun.Name)
		r.decisionChannel <- schedDecision{action: DROP}
		// TODO check if this is a correct assumption to make
	} else if offloadingTarget.IsLoadBalancer || r.Fun.SupportsArch(offloadingTarget.Arch) {
		handleOffload(r, offloadingTarget.APIUrl())
	} else {
		dropRequest(r)
	}
}
