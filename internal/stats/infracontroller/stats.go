// Package infracontroller stores live statistics under the owning controller's lock.
package infracontroller

import (
	"maps"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
	lb "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
)

type Observation struct {
	At                                                time.Time
	Duration                                          time.Duration
	Reset, DiscoveryOK, LBAvailable, EnergyOK, CostOK bool
	Expected, Sampled                                 int
	Traffic                                           lb.RingTelemetrySnapshot
	EnergyKWh, Cost                                   float64
	StateVersion                                      int64
	CPU, Memory                                       float64
}

type Counters struct {
	ObserveCount, HoldCount, ScaleOutAccepted, ScaleOutCompleted, ScaleOutFailed, StandbyResumes int64
	ScaleInAccepted, ScaleInSuspended, ScaleInTerminated, ScaleInFailed, StandbyExpired          int64
	WakeCount, WakeRequests, WakeRejected, WakeNoop, WakeResumed, WakeProvisioned, WakeFailed    int64
	RejectedCount, Duplicates, Evicted, Completed, Partial, Failed                               int64
	Requested, Scheduled                                                                         int64
	LastAction                                                                                   string
	LastActionAt                                                                                 time.Time
	Observation                                                                                  Observation
}

type Flavor struct {
	Selected, Provisioned, Resumed, Failed int64
	Boot                                   window.DurationStats
}

type Registry struct {
	Counters
	recent   [5]Command
	count    int
	failures map[string]int64
	flavors  map[string]Flavor
	timings  map[string]window.Ring[time.Duration]
}

type Snapshot struct {
	Counters
	Recent   []Command
	Failures map[string]int64
	Flavors  map[string]Flavor
	Timings  map[string]window.Ring[time.Duration]
}

// Detach the controller counters and windows before computing HTTP summaries.
func (r *Registry) Snapshot() Snapshot {
	s := Snapshot{
		Counters: r.Counters,
		Recent:   append([]Command{}, r.recent[:r.count]...),
		Failures: maps.Clone(r.failures),
		Flavors:  maps.Clone(r.flavors),
		Timings:  make(map[string]window.Ring[time.Duration], len(r.timings)),
	}
	if s.Failures == nil {
		s.Failures = map[string]int64{}
	}
	for k, v := range r.timings {
		s.Timings[k] = v.Clone()
	}
	return s
}

// Keep the last control observation and its collection time.
func (r *Registry) Observe(o Observation) {
	r.ObserveCount++
	if !o.At.Before(r.Observation.At) {
		r.Observation = o
	}
	r.Record("observe", o.Duration)
}

// Group failures by controller reason.
func (r *Registry) Failure(category string) {
	if r.failures == nil {
		r.failures = make(map[string]int64)
	}
	r.failures[category]++
}

// Record accepts only fixed operation names. Compute quantiles on the private
// snapshot so sorting never blocks command execution.
func (r *Registry) Record(stage string, d time.Duration) {
	if r.timings == nil {
		r.timings = make(map[string]window.Ring[time.Duration])
	}
	w := r.timings[stage]
	w.Add(d, window.DefaultSize)
	r.timings[stage] = w
}

// Count a flavor selection before provisioning completes.
func (r *Registry) Select(name string) {
	if r.flavors == nil {
		r.flavors = make(map[string]Flavor)
	}
	f := r.flavors[name]
	f.Selected++
	r.flavors[name] = f
}

// Distinguish a fresh boot from a resume when the node reaches readiness.
func (r *Registry) ScaleOut(name string, elapsed time.Duration, resume, success bool) {
	f := r.flavors[name]
	switch {
	case !success:
		f.Failed++
		r.ScaleOutFailed++
	case resume:
		f.Resumed++
		r.StandbyResumes++
		r.Record("resume", elapsed)
	default:
		f.Provisioned++
		f.Boot.Observe(elapsed)
		r.Record("scale_out", elapsed)
	}
	if success {
		r.ScaleOutCompleted++
	}
	r.flavors[name] = f
}
