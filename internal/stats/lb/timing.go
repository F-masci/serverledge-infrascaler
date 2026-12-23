package lb

import (
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// Timing covers the LB's successful HTTP exchange, including the response write.
//
//	                     Response
//	├─────────────────────────────────────────────────────┤
//	┌───────────────┬─────────────┬───────────────────────┐
//	│    Routing    │  WakeWait   │         Proxy         │
//	└───────────────┴─────────────┴───────────────────────┘
//	                                 ├─ WorkerResponse ─┤
//
// Routing includes selection before and after the optional hold. WorkerResponse
// overlaps Proxy and is available only with synchronous worker feedback.
type Timing struct {
	Response, Routing, WakeWait, WorkerResponse time.Duration
}

type TimingStats struct {
	Response, Routing, WakeWait, Proxy, WorkerResponse window.DurationStats
	ResponseQuantiles                                  window.Quantiles
}

type TimingWindow struct {
	mu      sync.Mutex
	samples window.Ring[Timing]
}

var SyncTimings, AsyncTimings TimingWindow

// Retain a completed synchronous exchange or async acknowledgement in its own window.
func (w *TimingWindow) Record(t Timing) {
	w.mu.Lock()
	w.samples.Add(t, window.DefaultSize)
	w.mu.Unlock()
}

// Snapshot copies the bounded sample set before computing statistics, so
// request completion never waits for sorting or JSON serialization.
func (w *TimingWindow) Snapshot() (s TimingStats) {
	var samples [window.DefaultSize]Timing
	w.mu.Lock()
	n := copy(samples[:], w.samples.Values())
	w.mu.Unlock()
	var responses [window.DefaultSize]time.Duration
	for i, t := range samples[:n] {
		responses[i] = t.Response
		s.Response.Observe(t.Response)
		s.Routing.Observe(t.Routing)
		// Proxy spans handoff to the final write, including the worker exchange.
		// WorkerResponse is a nested measurement and must not be subtracted twice.
		s.Proxy.Observe(t.Response - t.Routing - t.WakeWait)
		// Optional phases have their own denominators. A mean over held requests
		// cannot be added to a mean over all responses.
		if t.WakeWait > 0 {
			s.WakeWait.Observe(t.WakeWait)
		}
		if t.WorkerResponse > 0 {
			s.WorkerResponse.Observe(t.WorkerResponse)
		}
	}
	s.ResponseQuantiles = window.ResponseQuantiles(responses[:n])
	return
}
