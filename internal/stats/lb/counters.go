package lb

import "sync/atomic"

type RuntimeCounters struct {
	InvokeRequests    atomic.Int64
	NonInvokeRequests atomic.Int64
	// CompletedRequests counts terminal HTTP invocations, including failures.
	CompletedRequests  atomic.Int64
	Forwarded          atomic.Int64
	Pending            atomic.Int64
	InFlight           atomic.Int64
	WaitingWake        atomic.Int64
	WarmStarts         atomic.Int64
	AsyncAccepted      atomic.Int64
	UnknownSuccess     atomic.Int64
	WorkerRejections   atomic.Int64
	WorkerErrors       atomic.Int64
	ProxyErrors        atomic.Int64
	Timeouts           atomic.Int64
	ConnectionFailures atomic.Int64
	Cancelled          atomic.Int64
	HTTP               [6]atomic.Int64
	ColdStarts         atomic.Int64
	UnknownFunction    atomic.Int64
	NoCompatibleRing   atomic.Int64
	NoCandidate        atomic.Int64
	SelectionFailure   atomic.Int64
	Fallbacks          atomic.Int64
	WakeTriggered      atomic.Int64
	WakeTimeouts       atomic.Int64
	TargetsAdded       atomic.Int64
	TargetsRemoved     atomic.Int64
}

var Counters RuntimeCounters

// Traffic is independent of the resettable control intervals used by the IC.
type Traffic struct {
	InvokeRequests     int64
	NonInvokeRequests  int64
	CompletedRequests  int64
	Forwarded          int64
	Pending            int64
	InFlight           int64
	WaitingWake        int64
	WarmStarts         int64
	AsyncAccepted      int64
	UnknownSuccess     int64
	WorkerRejections   int64
	WorkerErrors       int64
	ProxyErrors        int64
	Timeouts           int64
	ConnectionFailures int64
	Cancelled          int64
	ColdStarts         int64
	UnknownFunction    int64
	NoCompatibleRing   int64
	NoCandidate        int64
	SelectionFailure   int64
	Fallbacks          int64
	WakeTriggered      int64
	WakeTimeouts       int64
	TargetsAdded       int64
	TargetsRemoved     int64
	HTTP               [6]int64
}

func (c *RuntimeCounters) Snapshot() Traffic {
	t := Traffic{
		InvokeRequests:     c.InvokeRequests.Load(),
		NonInvokeRequests:  c.NonInvokeRequests.Load(),
		CompletedRequests:  c.CompletedRequests.Load(),
		Forwarded:          c.Forwarded.Load(),
		Pending:            c.Pending.Load(),
		InFlight:           c.InFlight.Load(),
		WaitingWake:        c.WaitingWake.Load(),
		WarmStarts:         c.WarmStarts.Load(),
		AsyncAccepted:      c.AsyncAccepted.Load(),
		UnknownSuccess:     c.UnknownSuccess.Load(),
		WorkerRejections:   c.WorkerRejections.Load(),
		WorkerErrors:       c.WorkerErrors.Load(),
		ProxyErrors:        c.ProxyErrors.Load(),
		Timeouts:           c.Timeouts.Load(),
		ConnectionFailures: c.ConnectionFailures.Load(),
		Cancelled:          c.Cancelled.Load(),
		ColdStarts:         c.ColdStarts.Load(),
		UnknownFunction:    c.UnknownFunction.Load(),
		NoCompatibleRing:   c.NoCompatibleRing.Load(),
		NoCandidate:        c.NoCandidate.Load(),
		SelectionFailure:   c.SelectionFailure.Load(),
		Fallbacks:          c.Fallbacks.Load(),
		WakeTriggered:      c.WakeTriggered.Load(),
		WakeTimeouts:       c.WakeTimeouts.Load(),
		TargetsAdded:       c.TargetsAdded.Load(),
		TargetsRemoved:     c.TargetsRemoved.Load(),
	}
	for i := range t.HTTP {
		t.HTTP[i] = c.HTTP[i].Load()
	}
	return t
}

// Count routing refusals before handoff. Upstream HTTP 429 responses are tracked separately.
func (t Traffic) LocalRejections() int64 {
	return t.UnknownFunction + t.NoCompatibleRing + t.NoCandidate + t.SelectionFailure + t.WakeTimeouts
}
