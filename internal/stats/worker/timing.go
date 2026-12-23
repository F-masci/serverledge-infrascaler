package worker

import (
	"maps"
	"sync"
	"time"
)

// TimingKey separates scheduler entry points and local container reuse.
type TimingKey struct {
	Function string
	Async    bool
	Warm     bool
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
	Response     time.Duration
	Dispatch     time.Duration
	Queue        time.Duration
	Preparation  time.Duration
	Execution    time.Duration
	RetryBackoff time.Duration
	Overhead     time.Duration
}

type LocalTotals struct {
	Count  uint64
	Queued uint64
	Sum    LocalTiming
}

// ForwardingKey distinguishes synchronous responses from asynchronous acknowledgements.
type ForwardingKey struct {
	Function string
	Async    bool
}

type ForwardingTotals struct {
	Count     uint64
	RoundTrip time.Duration
}

type timingStore struct {
	mu        sync.RWMutex
	local     map[TimingKey]LocalTotals
	forwarded map[ForwardingKey]ForwardingTotals
}

func (t *timingStore) recordLocal(key TimingKey, sample LocalTiming) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.local == nil {
		t.local = make(map[TimingKey]LocalTotals)
	}
	v := t.local[key]
	v.Count++
	if sample.Queue > 0 {
		v.Queued++
	}
	v.Sum.Response += sample.Response
	v.Sum.Dispatch += sample.Dispatch
	v.Sum.Queue += sample.Queue
	v.Sum.Preparation += sample.Preparation
	v.Sum.Execution += sample.Execution
	v.Sum.RetryBackoff += sample.RetryBackoff
	v.Sum.Overhead += sample.Overhead
	t.local[key] = v
}

// RecordForwarding measures a successful outbound HTTP exchange at the sender.
func (s *Store) RecordForwarding(key ForwardingKey, elapsed time.Duration) {
	t := &s.timing
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.forwarded == nil {
		t.forwarded = make(map[ForwardingKey]ForwardingTotals)
	}
	v := t.forwarded[key]
	v.Count++
	v.RoundTrip += elapsed
	t.forwarded[key] = v
}

func (s *Store) LocalTimings() map[TimingKey]LocalTotals {
	s.timing.mu.RLock()
	defer s.timing.mu.RUnlock()
	return maps.Clone(s.timing.local)
}

func (s *Store) ForwardingTimings() map[ForwardingKey]ForwardingTotals {
	s.timing.mu.RLock()
	defer s.timing.mu.RUnlock()
	return maps.Clone(s.timing.forwarded)
}
