package lb

import "sync/atomic"

type RuntimeCounters struct {
	InvokeRequests    atomic.Int64
	NonInvokeRequests atomic.Int64
	CompletedRequests atomic.Int64
	ColdStarts        atomic.Int64
	Rejections        atomic.Int64
	Fallbacks         atomic.Int64
	WakeTriggered     atomic.Int64
	WakeTimeouts      atomic.Int64
	TargetsAdded      atomic.Int64
	TargetsRemoved    atomic.Int64
}

var Counters RuntimeCounters
