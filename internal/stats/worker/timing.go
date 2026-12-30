package worker

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// TimingKey separates scheduler entry points and local container reuse.
type TimingKey struct {
	Function string
	Async    bool
	Warm     bool
}

// DockerTiming is immutable once the container becomes available. All three
// durations are part of Dispatch. Create includes any image pull attempt.
type DockerTiming struct {
	Create, CodeCopy, Start time.Duration
	ImagePull               bool
}

// LocalTiming covers arrival through the worker's response timestamp.
//
//	                                Response
//	├──────────────────────────────────────────────────────────────────────┤
//	┌──────────┬───────┬─────────────┬───────────┬──────────────┬──────────┐
//	│ Dispatch │ Queue │ Preparation │ Execution │ RetryBackoff │ Overhead │
//	└──────────┴───────┴─────────────┴───────────┴──────────────┴──────────┘
//
// The terms partition elapsed time. They can interleave during scheduling and retries.
// Dispatch includes resource acquisition and container creation outside the FIFO.
// Queue measures FIFO residence. Preparation runs from dispatch to ExecuteProfiled.
// Execution excludes the scheduled retry sleeps counted in RetryBackoff.
// Overhead covers the remaining time around the executor call, including profiling.
// ExecutionReport.InitTime and QueueingTime overlap these terms and must not be added.
type LocalTiming struct {
	Docker       *DockerTiming
	Response     time.Duration
	Dispatch     time.Duration
	Queue        time.Duration
	Preparation  time.Duration
	Execution    time.Duration
	RetryBackoff time.Duration
	Overhead     time.Duration
}

// ForwardingKey distinguishes synchronous responses from asynchronous acknowledgements.
type ForwardingKey struct {
	Function string
	Async    bool
}

// An execution without a configured target is excluded from the SLO denominator.
type sloOutcome uint8

const (
	noSLO sloOutcome = iota
	sloMet
	sloViolated
)

type localWindow struct {
	execution window.DurationStats
	samples   window.Ring[LocalTiming]
	outcomes  window.Ring[sloOutcome]
}

// RecordForwarding measures a successful outbound HTTP exchange at the sender.
func (s *Store) RecordForwarding(key ForwardingKey, elapsed time.Duration) {
	t := &s.registry
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.touch(key.Function)
	if f.forwarded == nil {
		f.forwarded = make(map[ForwardingKey]*window.Ring[time.Duration])
	}
	m := f.forwarded
	if m[key] == nil {
		m[key] = new(window.Ring[time.Duration])
	}
	m[key].Add(elapsed, t.size)
}

type DockerStats struct {
	Create, CodeCopy, Start window.DurationStats
	ImagePulls              int
}

type LocalTimingStats struct {
	CumulativeExecution                                                       window.DurationStats
	Docker                                                                    *DockerStats
	SLOMet, SLOViolated                                                       int
	Response, Dispatch, Queue, Preparation, Execution, RetryBackoff, Overhead window.DurationStats
	ResponseQuantiles                                                         window.Quantiles
}

// Pair each local response with its SLO outcome before sorting a copy for quantiles.
func summarize(samples []LocalTiming, outcomes []sloOutcome) (v LocalTimingStats) {
	responses := make([]time.Duration, len(samples))
	for i, x := range samples {
		switch outcomes[i] {
		case sloMet:
			v.SLOMet++
		case sloViolated:
			v.SLOViolated++
		}
		responses[i] = x.Response
		v.Response.Observe(x.Response)
		v.Dispatch.Observe(x.Dispatch)
		v.Queue.Observe(x.Queue)
		v.Preparation.Observe(x.Preparation)
		v.Execution.Observe(x.Execution)
		v.RetryBackoff.Observe(x.RetryBackoff)
		v.Overhead.Observe(x.Overhead)
		if d := x.Docker; d != nil {
			if v.Docker == nil {
				v.Docker = &DockerStats{}
			}
			v.Docker.Create.Observe(d.Create)
			v.Docker.CodeCopy.Observe(d.CodeCopy)
			v.Docker.Start.Observe(d.Start)
			if d.ImagePull {
				v.Docker.ImagePulls++
			}
		}
	}
	v.ResponseQuantiles = window.ResponseQuantiles(responses)
	return
}

// Summarize one duration series, including zero-length observations.
func durations(values []time.Duration) (v window.DurationStats) {
	for _, x := range values {
		v.Observe(x)
	}
	return
}
