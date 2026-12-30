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

type TimingSummary struct {
	Response, Routing, WakeWait, Proxy, WorkerResponse window.DurationStats
	ResponseQuantiles                                  window.Quantiles
}

type TimingStats struct {
	ResponseBinsNS map[int64]uint64
	Window         TimingSummary
	Cumulative     TimingSummary
}

type TimingWindow struct {
	mu      sync.Mutex
	samples window.Ring[Timing]
	total   struct {
		response, routing, wakeWait, proxy, workerResponse window.DurationStats
		hist                                               window.Histogram
	}
}

var SyncTimings, AsyncTimings TimingWindow

// Retain a completed synchronous exchange or async acknowledgement in its own
// sliding window while also updating run-wide cumulative accumulators.
func (w *TimingWindow) Record(t Timing) {
	w.mu.Lock()
	w.samples.Add(t, window.DefaultSize)
	w.total.response.Observe(t.Response)
	w.total.routing.Observe(t.Routing)
	w.total.proxy.Observe(t.Response - t.Routing - t.WakeWait)
	if t.WakeWait > 0 {
		w.total.wakeWait.Observe(t.WakeWait)
	}
	if t.WorkerResponse > 0 {
		w.total.workerResponse.Observe(t.WorkerResponse)
	}
	w.total.hist.Observe(t.Response)
	w.mu.Unlock()
}

// Snapshot copies the bounded sample set and cumulative histogram before
// computing statistics, so request completion never waits for sorting or JSON serialization.
func (w *TimingWindow) Snapshot() (s TimingStats) {
	var samples [window.DefaultSize]Timing
	w.mu.Lock()
	n := copy(samples[:], w.samples.Values())
	s.Cumulative.Response = w.total.response
	s.Cumulative.Routing = w.total.routing
	s.Cumulative.WakeWait = w.total.wakeWait
	s.Cumulative.Proxy = w.total.proxy
	s.Cumulative.WorkerResponse = w.total.workerResponse
	hist := w.total.hist.Clone()
	w.mu.Unlock()
	var responses [window.DefaultSize]time.Duration
	for i, t := range samples[:n] {
		responses[i] = t.Response
		s.Window.Response.Observe(t.Response)
		s.Window.Routing.Observe(t.Routing)
		// Proxy spans handoff to the final write, including the worker exchange.
		// WorkerResponse is a nested measurement and must not be subtracted twice.
		s.Window.Proxy.Observe(t.Response - t.Routing - t.WakeWait)
		// Optional phases have their own denominators. A mean over held requests
		// cannot be added to a mean over all responses.
		if t.WakeWait > 0 {
			s.Window.WakeWait.Observe(t.WakeWait)
		}
		if t.WorkerResponse > 0 {
			s.Window.WorkerResponse.Observe(t.WorkerResponse)
		}
	}
	s.Window.ResponseQuantiles = window.ResponseQuantiles(responses[:n])
	s.Cumulative.ResponseQuantiles = hist.Quantiles()
	s.ResponseBinsNS = hist.BinsNS()
	return
}
