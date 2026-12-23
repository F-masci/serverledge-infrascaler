package worker

import (
	"slices"
	"time"
)

type ContainerCounters struct {
	ColdCreated, PrewarmCreated, CreationFailures, DestructionFailures                  uint64
	Expired, Evicted, Removed, Shutdown                                                 uint64
	PrewarmRequested, PrewarmFailures, PrewarmUsed, PrewarmUsedDestroyed, PrewarmUnused uint64
	EvictedMB, EvictedUnused                                                            uint64
}

type closedSample struct {
	lifetime, idle time.Duration
	uses           uint64
}

type evictionSample struct {
	idle time.Duration
	uses uint64
}

type containerSeries struct {
	ContainerCounters
	creation, firstUse window[time.Duration]
	closed             window[closedSample]
	evictions          window[evictionSample]
}

func (t *functionRegistry) updateContainers(name string, record func(*containerSeries, int)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	record(&t.containers, t.lifeSize)
	record(&t.touch(name).containers, t.lifeSize)
}

func (c containerSeries) clone() containerSeries {
	c.creation.values = slices.Clone(c.creation.values)
	c.firstUse.values = slices.Clone(c.firstUse.values)
	c.closed.values = slices.Clone(c.closed.values)
	c.evictions.values = slices.Clone(c.evictions.values)
	return c
}

type CountStats struct {
	Count         int
	Min, Max, Sum uint64
}

func (s *CountStats) observe(n uint64) {
	if s.Count == 0 || n < s.Min {
		s.Min = n
	}
	s.Max = max(s.Max, n)
	s.Sum += n
	s.Count++
}

func (s CountStats) Mean() float64 {
	if s.Count == 0 {
		return 0
	}
	return float64(s.Sum) / float64(s.Count)
}

type ContainerStats struct {
	ContainerCounters
	Creation, FirstUse, Lifetime, Idle, Busy, IdleAtEviction DurationStats
	Invocations, Reuses, InvocationsAtEviction               CountStats
}

// Utilization is weighted by lifetime across the same closed containers.
func (c ContainerStats) Utilization() float64 {
	if c.Lifetime.Sum == 0 {
		return 0
	}
	return float64(c.Busy.Sum) / float64(c.Lifetime.Sum)
}

func (c containerSeries) stats() ContainerStats {
	v := ContainerStats{ContainerCounters: c.ContainerCounters, Creation: durations(c.creation.values), FirstUse: durations(c.firstUse.values)}
	for _, x := range c.closed.values {
		v.Lifetime.observe(x.lifetime)
		v.Idle.observe(x.idle)
		v.Busy.observe(x.lifetime - x.idle)
		v.Invocations.observe(x.uses)
		v.Reuses.observe(max(1, x.uses) - 1)
	}
	for _, x := range c.evictions.values {
		v.IdleAtEviction.observe(x.idle)
		v.InvocationsAtEviction.observe(x.uses)
	}
	return v
}
