package worker

import (
	"sync/atomic"
	"time"
)

type DropReason uint8

const (
	InsufficientResources DropReason = iota
	UnsupportedArchitecture
	QueueFull
	ContainerError
	NoOffloadTarget
	OffloadingDisabled
	dropReasons
)

type schedulerCounters struct {
	localCold                     atomic.Int64
	queueLength, queueCapacity    atomic.Int64
	local, remote, remoteFailures atomic.Int64
	drops                         [dropReasons]atomic.Int64
}

type Scheduling struct {
	AcceptedCold                              int64
	SyncSubmissions, AsyncSubmissions         int64
	QueueLength, QueueCapacity                int64
	LocalDecisions, Offloads, OffloadFailures int64
	Drops                                     int64
	DropReasons                               [dropReasons]int64
}

// Publish FIFO occupancy after an enqueue or dequeue.
func (s *Store) SetQueue(length, capacity int) {
	s.scheduler.queueCapacity.Store(int64(capacity))
	s.scheduler.queueLength.Store(int64(length))
}

// Count a local dispatch before its outcome is known.
func (s *Store) RecordLocalDecision(function string, warm bool) {
	s.scheduler.local.Add(1)
	if !warm {
		s.scheduler.localCold.Add(1)
	}
	s.registry.mu.Lock()
	w := &s.registry.touch(function).workload
	w.Accepted++
	if !warm {
		w.AcceptedCold++
	}
	s.registry.mu.Unlock()
}

// Count a remote decision before attempting the HTTP exchange.
func (s *Store) RecordOffload(function string) {
	s.RecordOffloadTo(function, "")
}

// An empty area denotes intra-zone forwarding.
func (s *Store) RecordOffloadTo(function, area string) {
	s.scheduler.remote.Add(1)
	s.registry.mu.Lock()
	s.registry.touch(function).workload.Offloads++
	if area != "" {
		if s.registry.destinations == nil {
			s.registry.destinations = make(map[string]uint64)
		}
		s.registry.destinations[area]++
	}
	s.registry.mu.Unlock()
}

// Record the sender outcome. An asynchronous success acknowledges submission only.
func (s *Store) RecordOffloadResult(function string, async, failed bool, elapsed time.Duration) {
	if failed {
		s.scheduler.remoteFailures.Add(1)
		s.registry.mu.Lock()
		s.registry.touch(function).workload.OffloadFailures++
		s.registry.mu.Unlock()
	}
	s.history.add(Invocation{Function: function, Async: async, Remote: true, Failed: failed, Elapsed: elapsed})
}

// Count one terminal scheduling refusal under its single reason.
func (s *Store) RecordDrop(function string, async bool, reason DropReason, elapsed time.Duration) {
	s.scheduler.drops[reason].Add(1)
	s.registry.mu.Lock()
	s.registry.touch(function).workload.Drops++
	s.registry.mu.Unlock()
	s.history.add(Invocation{Function: function, Async: async, Dropped: true, Reason: reason, Elapsed: elapsed})
}

// Derive total drops from the same reason counts returned to the caller.
func (s *Store) scheduling() Scheduling {
	c := &s.scheduler
	v := Scheduling{
		AcceptedCold:    c.localCold.Load(),
		SyncSubmissions: s.syncSubmissions.Load(), AsyncSubmissions: s.asyncSubmissions.Load(),
		QueueLength: c.queueLength.Load(), QueueCapacity: c.queueCapacity.Load(),
		LocalDecisions: c.local.Load(), Offloads: c.remote.Load(), OffloadFailures: c.remoteFailures.Load(),
	}
	for i := range c.drops {
		v.DropReasons[i] = c.drops[i].Load()
		v.Drops += v.DropReasons[i]
	}
	return v
}
