package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

func modifyResponse(isAware bool) func(*http.Response) error {
	return func(res *http.Response) error {

		// Here we read the body, and then we restore it. This is done to avoid a potential race condition:
		// the main thread of this LB will send the body back to the original user/caller, since it's acting as a
		// reverse proxy. In the meantime UpdateBandit will try to read the same stream of data to get the
		// stats about the execution, to update the bandit. Even if the goroutine tries to restore the response after
		// reading it, chaches are that that won't happen quick eough (and it will not be a reliable solution anyway),
		// so the solution here is the following:
		// 1. We read the response body
		// 2. We extract the fileds needed to update the bandit, and we pass those to UpdateBandit
		// 3. We restore the response body so that it can be read by the ProxyBalancer in order to send it back to the user.
		// All of this is because we don't want to call UpdateBandit synchronously, since that would add more
		// latency for the final user.
		bodyBytes, err := io.ReadAll(res.Body)
		if err != nil {
			return err
		}
		_ = res.Body.Close()

		res.Body = io.NopCloser(bytes.NewBuffer(bodyBytes)) // reset the body, as discussed earlier

		// Extract the necessary data for UpdateBandit
		nodeArch := res.Header.Get("Serverledge-Node-Arch")
		reqPath := res.Request.URL.Path
		reqID := res.Request.Header.Get("Serverledge-MAB-Request-ID")
		machineTag := res.Header.Get("Serverledge-Node-Tag")

		nodeName :=
			res.Header.Get(
				"Serverledge-Node-Name",
			)

		if isAware {
			// The decision record must be retrieved before the goroutine is started.
			// This ensures that the proxy cleanup cannot delete it in the meantime.
			decision, hasDecision := mab.GlobalDecisionStorage.RetrieveAndDelete(reqID)

			if hasDecision {
				feedback := mab.ExecutionFeedback{NodeName: nodeName}

				go func(data []byte, path string, tag string, decision mab.DecisionRecord, feedback mab.ExecutionFeedback) {
					if err := mab.UpdateBandit(data, path, tag, decision, feedback); err != nil {
						logging.L().Warn("failed to update MAB bandit", "path", path, "tag", tag, "err", err)
					}
				}(
					bodyBytes,
					reqPath,
					machineTag,
					decision,
					feedback,
				)
			}
		}

		freeMemStr := res.Header.Get("Serverledge-Free-Mem")
		freeCpuStr := res.Header.Get("Serverledge-Free-CPU")
		timestampStr := res.Header.Get("Serverledge-Timestamp")
		warmStartStr := res.Header.Get("Serverledge-Warm-Start")
		latencyCostStr := res.Header.Get("Serverledge-Latency-Cost-S")

		if warmStartStr != "" {
			latencyCostS, _ := strconv.ParseFloat(latencyCostStr, 64)
			if res.Request != nil {
				if holdStr := res.Request.Header.Get("Serverledge-Hold-Wait-S"); holdStr != "" {
					if holdWaitS, err := strconv.ParseFloat(holdStr, 64); err == nil && holdWaitS > 0 {
						latencyCostS += holdWaitS
					}
				}
			}
			isColdStart := warmStartStr != "true"
			lbstats.RingTelemetry.RecordCompletion(machineTag, isColdStart, latencyCostS)
		}
		// Synchronous responses carry worker feedback. Async acceptance is a
		// separate 200 response with a ReqId, without an execution report.
		if request, ok := res.Request.Context().Value(invocationKey{}).(*invocation); ok && res.StatusCode/100 == 2 {
			switch warmStartStr {
			case "true", "false":
				if warmStartStr == "true" {
					request.result = lbstats.Warm
					lbstats.Counters.WarmStarts.Add(1)
				} else {
					request.result = lbstats.Cold
					lbstats.Counters.ColdStarts.Add(1)
				}
				request.window = &lbstats.SyncTimings
				if seconds, err := strconv.ParseFloat(res.Header.Get("Serverledge-Response-Time-S"), 64); err == nil && seconds > 0 && seconds < float64(1<<63)/float64(time.Second) {
					request.timing.WorkerResponse = time.Duration(seconds * float64(time.Second))
				}
			default:
				var ack function.AsyncResponse
				if json.Unmarshal(bodyBytes, &ack) == nil && ack.ReqId != "" {
					request.result = lbstats.Async
					request.window = &lbstats.AsyncTimings
					lbstats.Counters.AsyncAccepted.Add(1)
				} else {
					lbstats.Counters.UnknownSuccess.Add(1)
				}
			}
		}

		if nodeName != "" && freeMemStr != "" {
			freeMem, err := strconv.ParseInt(freeMemStr, 10, 64)
			freeCpu, err2 := strconv.ParseFloat(freeCpuStr, 64)
			timestamp, err3 := strconv.ParseInt(timestampStr, 10, 64)

			if err == nil && err2 == nil && err3 == nil {
				topology.NodeMetrics.Update(nodeName, freeMem, 0, timestamp, freeCpu)

				logging.L().Debug("updated node capacity from response headers", "node", nodeName, "free_mb", freeMem, "free_cpu", freeCpu)
			} else {
				logging.L().Warn("failed to parse node capacity headers", "node", nodeName, "mem_err", err, "cpu_err", err2)
			}
		}

		// Remove the no-longer-needed headers
		res.Header.Del("Serverledge-Node-Name")
		res.Header.Del("Serverledge-Free-Mem")
		res.Header.Del("Serverledge-Free-CPU")
		res.Header.Del("Serverledge-MAB-Request-ID")
		res.Header.Del("Serverledge-Node-Tag")
		res.Header.Del("Serverledge-Response-Time-S")
		res.Header.Del("Serverledge-Warm-Start")
		res.Header.Del("Serverledge-Latency-Cost-S")

		// for experiments: we need to know which node ran the function
		res.Header.Set("Serverledge-Node-Arch", nodeArch)

		return nil
	}
}
