package scheduling

import (
	"fmt"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/profiling"
)

const HANDLER_DIR = "/app"

// Execute serves a request on the specified container.
func Execute(cont *container.Container, r *scheduledRequest, isWarm bool) error {

	logging.L().Debug("executing function on container",
		"function", r.Fun.Name,
		"container_id", cont.ID,
		"warm", isWarm,
	)

	var req executor.InvocationRequest
	if r.Fun.Runtime == container.CUSTOM_RUNTIME {
		req = executor.InvocationRequest{Params: r.Params, ReturnOutput: r.ReturnOutput}
	} else {
		cmd := container.RuntimeToInfo[r.Fun.Runtime].InvocationCmd
		req = executor.InvocationRequest{
			Command:      cmd,
			Params:       r.Params,
			Handler:      r.Fun.Handler,
			HandlerDir:   HANDLER_DIR,
			ReturnOutput: r.ReturnOutput,
		}
	}

	t0 := time.Now()
	initTime := t0.Sub(r.Arrival).Seconds()
	response,
		invocationWait,
		executionWallTime,
		resourceProfile,
		nodeEnvironment,
		keplerEnergyProfile,
		executionErr :=
		container.ExecuteProfiled(
			cont,
			&req,
			isWarm,
		)

	// Failed attempts also carry a resource profile and placement.
	r.ResourceProfile = resourceProfile
	r.KeplerEnergy = keplerEnergyProfile
	profiling.LogKeplerInvocationEnergyProfile(keplerEnergyProfile)

	r.IsWarmStart = isWarm

	// Response ends before report export, container release and HTTP encoding.
	// Queue is FIFO residence between arrival and dispatch.
	// Dispatch + Queue + Preparation = t0 - Arrival.
	// Execution + RetryBackoff + Overhead = completedAt - t0.
	completedAt := time.Now()
	r.timing.Response = completedAt.Sub(r.Arrival)
	r.timing.Dispatch = r.dispatchedAt.Sub(r.Arrival) - r.timing.Queue
	r.timing.Preparation = t0.Sub(r.dispatchedAt)
	// The executor wall interval includes retry sleeps. Profiling around it
	// contributes to the response but is outside the executor interval.
	r.timing.RetryBackoff = invocationWait
	r.timing.Execution = executionWallTime - invocationWait
	r.timing.Overhead = completedAt.Sub(t0) - executionWallTime
	if d := cont.Docker; !isWarm && d != nil {
		r.timing.Docker = d
		r.ColdStart = &function.ColdStartTiming{
			Create: d.Create.Seconds(), CodeCopy: d.CodeCopy.Seconds(), Start: d.Start.Seconds(), ImagePull: d.ImagePull,
			Dispatch: r.timing.Dispatch.Seconds(), Queue: r.timing.Queue.Seconds(),
			Preparation: r.timing.Preparation.Seconds(), RetryBackoff: r.timing.RetryBackoff.Seconds(),
			Overhead: r.timing.Overhead.Seconds(),
		}
	}
	r.Duration = r.timing.Execution.Seconds()
	r.ResponseTime = r.timing.Response.Seconds()

	// InitTime = Dispatch + Queue + Preparation + RetryBackoff.
	// QueueingTime, when present, runs from arrival to dequeue and overlaps InitTime.
	r.InitTime = initTime + invocationWait.Seconds()
	r.ExecutionArea = node.LocalNode.Area
	r.ExecutionNode = node.LocalNode.Key
	executionSucceeded := executionErr == nil && response != nil && response.Success

	executionErrorText := ""

	switch {
	case executionErr != nil:
		executionErrorText = executionErr.Error()

	case response == nil:
		executionErrorText = "missing_invocation_result"

	case !response.Success:
		executionErrorText = "function_execution_failed"
	}

	profiling.LogInvocationResourceProfile(
		r.Id(),
		r.Fun.Name,
		node.LocalNode.MachineTag,
		node.LocalNode.Key,
		isWarm,
		resourceProfile,
	)

	sampleTiming := profiling.InvocationTiming{}

	if isWarm {
		sampleTiming.DurationMs = r.Duration * 1000.0
		sampleTiming.ResponseTimeMs = r.ResponseTime * 1000.0
		sampleTiming.QueueingTimeMs = r.QueueingTime * 1000.0
		sampleTiming.OffloadLatencyMs = r.OffloadLatency * 1000.0
		sampleTiming.InvocationWaitMs = float64(invocationWait) / float64(time.Millisecond)
		sampleTiming.ExecutionWallTimeMs = float64(executionWallTime) / float64(time.Millisecond)
	} else {
		sampleTiming.InitTimeMs = r.InitTime * 1000.0
	}

	sample := profiling.BuildInvocationSample(
		profiling.InvocationSampleInput{
			RequestID:    r.Id(),
			FunctionName: r.Fun.Name,
			MachineTag:   node.LocalNode.MachineTag,
			NodeName:     node.LocalNode.Key,
			ContainerID:  cont.ID,

			ConfiguredCPUs:     r.Fun.CPUDemand,
			ConfiguredMemoryMB: r.Fun.MemoryMB,

			WarmStart:          isWarm,
			ExecutionSucceeded: executionSucceeded,
			ExecutionError:     executionErrorText,

			Timing:          sampleTiming,
			Profile:         resourceProfile,
			NodeEnvironment: nodeEnvironment,
		},
	)

	// The completion notification is sent before the deferred export runs.
	// Consequently a filesystem write cannot keep the container unavailable.
	defer func() {
		if err := profiling.ExportInvocationSample(sample); err != nil {
			logging.L().Warn("profiling sample export failed", "req_id", r.Id(), "function", r.Fun.Name, "err", err)
		}
	}()

	if executionErr != nil {
		logs, errLog := container.GetLog(cont.ID)

		if errLog == nil {
			logging.L().Debug("container execution output", "container_id", cont.ID, "logs", logs)
		} else {
			logging.L().Warn("failed to fetch container logs", "container_id", cont.ID, "err", errLog)
		}

		node.HandleCompletion(cont, r.Fun)
		completions <- &completionNotification{
			funcName: r.Fun.Name,
		}

		return fmt.Errorf("[%s] Execution failed on container %v: %v ", r.Request, cont.ID, executionErr)
	}

	if response == nil || !response.Success {
		node.HandleCompletion(cont, r.Fun)
		completions <- &completionNotification{
			funcName: r.Fun.Name,
		}

		return fmt.Errorf("[%s] Function execution failed %v", r.Request, cont.ID)
	}

	r.Result = response.Result
	r.Output = response.Output
	node.HandleCompletion(cont, r.Fun)
	completions <- &completionNotification{
		funcName: r.Fun.Name,
		report:   *r.ExecutionReport,
	}

	return nil
}
