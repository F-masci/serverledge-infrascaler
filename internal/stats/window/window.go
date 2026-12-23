// Package window provides fixed-size sample storage and read-time summaries.
// Callers synchronize access and keep the capacity constant for each ring.
package window

import (
	"slices"
	"time"
)

const DefaultSize = 500

type Ring[T any] struct {
	values []T
	next   int
}

// Append until full, then replace the oldest sample.
func (w *Ring[T]) Add(value T, size int) {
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

// Values borrows the backing slice in storage order, not chronological order.
func (w Ring[T]) Values() []T { return w.values }

// Ordered returns an independent copy from oldest to newest, including
// the wrap-around of a full ring. No timestamp sort is needed.
func (w Ring[T]) Ordered() []T {
	out := make([]T, 0, len(w.values))
	out = append(out, w.values[w.next:]...)
	return append(out, w.values[:w.next]...)
}

// Detach the stored samples for a read-only summary outside the owner lock.
func (w Ring[T]) Clone() Ring[T] {
	w.values = slices.Clone(w.values)
	return w
}

type DurationStats struct {
	Count, PositiveCount int
	Sum, Min, Max        time.Duration
}

// Return the arithmetic mean. A zero count distinguishes an empty series from a zero duration.
func (d DurationStats) Mean() time.Duration {
	if d.Count == 0 {
		return 0
	}
	return d.Sum / time.Duration(d.Count)
}

// Include zero durations in the mean and track positive durations separately.
func (d *DurationStats) Observe(v time.Duration) {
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

type Quantiles struct{ P50, P90, P95, P99 time.Duration }

// ResponseQuantiles sorts the caller's scratch slice in place.
func ResponseQuantiles(responses []time.Duration) Quantiles {
	if len(responses) == 0 {
		return Quantiles{}
	}
	slices.Sort(responses)
	// Nearest rank, using zero-based indices.
	q := func(p int) time.Duration { return responses[(p*len(responses)-1)/100] }

	return Quantiles{P50: q(50), P90: q(90), P95: q(95), P99: q(99)}
}
