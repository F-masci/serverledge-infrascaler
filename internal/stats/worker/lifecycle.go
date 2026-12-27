package worker

import "time"

// Lifecycle belongs to a single live container. The pool lock serializes
// transitions. Concurrent requests share the same busy interval.
type Lifecycle struct {
	created, idleSince time.Time
	idle               time.Duration
	uses               uint64
	prewarmed          bool
}

type RemovalReason string

const (
	Expired          RemovalReason = "expired"
	MemoryPressure   RemovalReason = "memory_pressure"
	ForcedCold       RemovalReason = "forced_cold"
	FunctionShutdown RemovalReason = "function_shutdown"
	NodeShutdown     RemovalReason = "node_shutdown"
)

// Count the containers requested before any creation attempt.
func (s *Store) RecordPrewarm(name string, count int64) {
	if count <= 0 {
		return
	}
	s.registry.updateContainers(name, func(c *containerSeries, _ int) { c.PrewarmRequested += uint64(count) })
}

// Measure creation up to readiness. A prewarmed container starts idle.
func (s *Store) RecordCreation(name string, prewarm bool, started, ready time.Time, success bool) Lifecycle {
	s.registry.updateContainers(name, func(c *containerSeries, n int) {
		if !success {
			c.CreationFailures++
			if prewarm {
				c.PrewarmFailures++
			}
			return
		}
		if prewarm {
			c.PrewarmCreated++
		} else {
			c.ColdCreated++
		}
		c.creation.Add(ready.Sub(started), n)
	})
	if !success {
		return Lifecycle{}
	}
	l := Lifecycle{created: ready, prewarmed: prewarm}
	if prewarm {
		l.idleSince = ready
	} else {
		l.uses = 1
	}
	return l
}

// RecordReuse handles both idle acquisitions and concurrent busy reuse.
func (s *Store) RecordReuse(name string, l *Lifecycle, now time.Time) {
	if l.created.IsZero() {
		return
	}
	if !l.idleSince.IsZero() {
		l.idle += now.Sub(l.idleSince)
		l.idleSince = time.Time{}
	}
	if l.prewarmed && l.uses == 0 {
		s.registry.updateContainers(name, func(c *containerSeries, n int) {
			c.PrewarmUsed++
			c.firstUse.Add(now.Sub(l.created), n)
		})
	}
	l.uses++
}

// Idle is called only when the last active invocation releases the container.
func (l *Lifecycle) Idle(now time.Time) { l.idleSince = now }

// RecordRemoval closes the last interval at the start of teardown. A failed
// destroy does not consume the lifecycle or release eviction memory.
func (s *Store) RecordRemoval(name string, l Lifecycle, reason RemovalReason, at time.Time, memoryMB int64, success bool) {
	s.registry.updateContainers(name, func(c *containerSeries, n int) {
		if !success {
			c.DestructionFailures++
			return
		}
		switch reason {
		case Expired:
			c.Expired++
		case FunctionShutdown, ForcedCold:
			c.Removed++
		case NodeShutdown:
			c.Shutdown++
		case MemoryPressure:
			c.Evicted++
			c.EvictedMB += uint64(max(memoryMB, 0))
		}
		if l.created.IsZero() {
			return
		}
		var finalIdle time.Duration
		if !l.idleSince.IsZero() {
			finalIdle = at.Sub(l.idleSince)
		}
		if l.prewarmed {
			if l.uses == 0 {
				c.PrewarmUnused++
			} else {
				c.PrewarmUsedDestroyed++
			}
		}
		c.closed.Add(closedSample{at.Sub(l.created), l.idle + finalIdle, l.uses}, n)
		if reason == MemoryPressure {
			if l.uses == 0 {
				c.EvictedUnused++
			}
			c.evictions.Add(evictionSample{finalIdle, l.uses}, n)
		}
	})
}
