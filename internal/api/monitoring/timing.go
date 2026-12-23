package monitoring

import (
	"sort"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

type Local struct {
	Function          string             `json:"function"`
	Async             bool               `json:"async"`
	Warm              bool               `json:"warm"`
	Response          shared.Duration    `json:"response"`
	Dispatch          shared.Duration    `json:"dispatch"`
	Queue             shared.Duration    `json:"queue"`
	Preparation       shared.Duration    `json:"preparation"`
	Execution         shared.Duration    `json:"execution"`
	RetryBackoff      shared.Duration    `json:"retry_backoff"`
	Overhead          shared.Duration    `json:"overhead"`
	ResponseQuantiles map[string]float64 `json:"response_quantiles_seconds"`
	SLOEvaluated      int                `json:"slo_evaluated"`
	SLOMet            int                `json:"slo_met"`
	SLOViolated       int                `json:"slo_violated"`
}

type Forwarding struct {
	Function  string          `json:"function"`
	Async     bool            `json:"async"`
	RoundTrip shared.Duration `json:"round_trip"`
}

func (v *Stats) setTimings(registry *worker.RegistrySnapshot) {
	local := registry.Local
	v.Local = make([]Local, 0, len(local))
	for key, t := range local {
		q := t.ResponseQuantiles
		v.Local = append(v.Local, Local{
			Function: key.Function, Async: key.Async, Warm: key.Warm,
			Response: shared.Seconds(t.Response), Dispatch: shared.Seconds(t.Dispatch),
			Queue: shared.Seconds(t.Queue), Preparation: shared.Seconds(t.Preparation),
			Execution: shared.Seconds(t.Execution), RetryBackoff: shared.Seconds(t.RetryBackoff), Overhead: shared.Seconds(t.Overhead),
			ResponseQuantiles: shared.Quantiles(q),
			SLOEvaluated:      t.SLOMet + t.SLOViolated, SLOMet: t.SLOMet, SLOViolated: t.SLOViolated,
		})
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
	v.Forwarded = make([]Forwarding, 0, len(remote))
	for key, t := range remote {
		v.Forwarded = append(v.Forwarded, Forwarding{Function: key.Function, Async: key.Async, RoundTrip: shared.Seconds(t)})
	}
	sort.Slice(v.Forwarded, func(i, j int) bool {
		a, b := v.Forwarded[i], v.Forwarded[j]
		if a.Function != b.Function {
			return a.Function < b.Function
		}
		return !a.Async && b.Async
	})
}
