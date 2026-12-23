package worker

import (
	"container/list"
	"slices"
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

// ForwardingKey distinguishes synchronous responses from asynchronous acknowledgements.
type ForwardingKey struct {
	Function string
	Async    bool
}

type window[T any] struct {
	values []T
	next   int
}

func (w *window[T]) add(value T, size int) {
	if w.values == nil {
		w.values = make([]T, 0, size)
	}
	if len(w.values) < size {
		w.values = append(w.values, value)
		return
	}
	w.values[w.next] = value
	w.next = (w.next + 1) % size
}

// Classify at execution time so later target changes do not affect past samples.
type localSample struct {
	LocalTiming
	hasSLO, met bool
}

type functionWindows struct {
	entry     *list.Element
	local     map[TimingKey]*window[localSample]
	forwarded map[ForwardingKey]*window[time.Duration]
}

type timingStore struct {
	mu          sync.Mutex
	size, limit int
	functions   map[string]*functionWindows
	recent      list.List
}

// Only writes refresh recency. Eviction removes all modes of a function together.
func (t *timingStore) touch(name string) *functionWindows {
	if f := t.functions[name]; f != nil {
		t.recent.MoveToFront(f.entry)
		return f
	}
	if len(t.functions) == t.limit {
		delete(t.functions, t.recent.Remove(t.recent.Back()).(string))
	}
	f := &functionWindows{entry: t.recent.PushFront(name), local: make(map[TimingKey]*window[localSample]), forwarded: make(map[ForwardingKey]*window[time.Duration])}
	t.functions[name] = f
	return f
}

func (t *timingStore) recordLocal(key TimingKey, sample localSample) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.touch(key.Function).local
	if m[key] == nil {
		m[key] = new(window[localSample])
	}
	m[key].add(sample, t.size)
}

// RecordForwarding measures a successful outbound HTTP exchange at the sender.
func (s *Store) RecordForwarding(key ForwardingKey, elapsed time.Duration) {
	t := &s.timing
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.touch(key.Function).forwarded
	if m[key] == nil {
		m[key] = new(window[time.Duration])
	}
	m[key].add(elapsed, t.size)
}

type DurationStats struct {
	Count, PositiveCount int
	Sum, Min, Max        time.Duration
}

func (d DurationStats) Mean() time.Duration {
	if d.Count == 0 {
		return 0
	}
	return d.Sum / time.Duration(d.Count)
}

func (d *DurationStats) observe(v time.Duration) {
	if d.Count == 0 || v < d.Min {
		d.Min = v
	}
	if d.Count == 0 || v > d.Max {
		d.Max = v
	}
	d.Count++
	if v > 0 {
		d.PositiveCount++
	}
	d.Sum += v
}

type LocalTimingStats struct {
	SLOMet, SLOViolated                                                       int
	Response, Dispatch, Queue, Preparation, Execution, RetryBackoff, Overhead DurationStats
	ResponseQuantiles                                                         struct{ P50, P90, P95, P99 time.Duration }
}

func summarize(samples []localSample) (v LocalTimingStats) {
	responses := make([]time.Duration, len(samples))
	for i, x := range samples {
		if x.hasSLO {
			if x.met {
				v.SLOMet++
			} else {
				v.SLOViolated++
			}
		}
		responses[i] = x.Response
		v.Response.observe(x.Response)
		v.Dispatch.observe(x.Dispatch)
		v.Queue.observe(x.Queue)
		v.Preparation.observe(x.Preparation)
		v.Execution.observe(x.Execution)
		v.RetryBackoff.observe(x.RetryBackoff)
		v.Overhead.observe(x.Overhead)
	}
	slices.Sort(responses)
	// Nearest rank, using zero-based indices.
	q := func(p int) time.Duration { return responses[(p*len(responses)-1)/100] }
	r := &v.ResponseQuantiles
	r.P50, r.P90, r.P95, r.P99 = q(50), q(90), q(95), q(99)
	return
}

// Copy samples under the lock so aggregation and sorting never block writers.
func (s *Store) LocalTimings() map[TimingKey]LocalTimingStats {
	t := &s.timing
	samples := make(map[TimingKey][]localSample)
	t.mu.Lock()
	for _, f := range t.functions {
		for k, w := range f.local {
			samples[k] = slices.Clone(w.values)
		}
	}
	t.mu.Unlock()
	result := make(map[TimingKey]LocalTimingStats, len(samples))
	for k, x := range samples {
		result[k] = summarize(x)
	}
	return result
}

func (s *Store) ForwardingTimings() map[ForwardingKey]DurationStats {
	t := &s.timing
	samples := make(map[ForwardingKey][]time.Duration)
	t.mu.Lock()
	for _, f := range t.functions {
		for k, w := range f.forwarded {
			samples[k] = slices.Clone(w.values)
		}
	}
	t.mu.Unlock()
	result := make(map[ForwardingKey]DurationStats, len(samples))
	for k, x := range samples {
		var d DurationStats
		for _, v := range x {
			d.observe(v)
		}
		result[k] = d
	}
	return result
}
func (s *Store) WindowSize() int { return s.timing.size }
