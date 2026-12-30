package monitoring

import (
	"sort"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

// Serialize local execution and sender round-trip windows in a stable order.
func setTimings(v *contract.Stats, registry *worker.RegistrySnapshot) {
	local := registry.Local
	v.Local = make([]contract.Local, 0, len(local))
	for key, t := range local {
		localTiming := contract.Local{
			CumulativeExecution: shared.Seconds(t.CumulativeExecution),
			Function:            key.Function, Async: key.Async, Warm: key.Warm,
			Response: shared.Seconds(t.Response), Dispatch: shared.Seconds(t.Dispatch),
			Queue: shared.Seconds(t.Queue), Preparation: shared.Seconds(t.Preparation),
			Execution:         shared.Seconds(t.Execution),
			RetryBackoff:      shared.Seconds(t.RetryBackoff),
			Overhead:          shared.Seconds(t.Overhead),
			ResponseQuantiles: shared.Quantiles(t.ResponseQuantiles),
			SLOEvaluated:      t.SLOMet + t.SLOViolated, SLOMet: t.SLOMet, SLOViolated: t.SLOViolated,
		}
		if d := t.Docker; d != nil {
			localTiming.Docker = &contract.DockerTiming{
				Create: shared.Seconds(d.Create), CodeCopy: shared.Seconds(d.CodeCopy),
				Start: shared.Seconds(d.Start), ImagePulls: d.ImagePulls,
			}
		}
		v.Local = append(v.Local, localTiming)
	}
	sort.Slice(v.Local, func(i, j int) bool {
		a, b := v.Local[i], v.Local[j]
		if a.Function != b.Function {
			return a.Function < b.Function
		}
		if a.Async != b.Async {
			return !a.Async
		}
		return !a.Warm && b.Warm
	})
	remote := registry.Forwarded
	v.Forwarded = make([]contract.Forwarding, 0, len(remote))
	for key, t := range remote {
		v.Forwarded = append(v.Forwarded, contract.Forwarding{
			Function:  key.Function,
			Async:     key.Async,
			RoundTrip: shared.Seconds(t),
		})
	}
	sort.Slice(v.Forwarded, func(i, j int) bool {
		a, b := v.Forwarded[i], v.Forwarded[j]
		if a.Function != b.Function {
			return a.Function < b.Function
		}
		return !a.Async && b.Async
	})
}
