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
	queueLength, queueCapacity    atomic.Int64
	local, remote, remoteFailures atomic.Int64
	drops                         [dropReasons]atomic.Int64
}

type Scheduling struct {
	SyncSubmissions, AsyncSubmissions         int64
	QueueLength, QueueCapacity                int64
	LocalDecisions, Offloads, OffloadFailures int64
	Drops                                     int64
	DropReasons                               [dropReasons]int64
}

func (s *Store) SetQueue(length, capacity int) {
	s.scheduler.queueCapacity.Store(int64(capacity))
	s.scheduler.queueLength.Store(int64(length))
}

func (s *Store) RecordLocalDecision() { s.scheduler.local.Add(1) }
func (s *Store) RecordOffload(function string) {
	s.scheduler.remote.Add(1)
	s.registry.mu.Lock()
	s.registry.touch(function).workload.Offloads++
	s.registry.mu.Unlock()
}
func (s *Store) RecordOffloadResult(function string, async, failed bool, elapsed time.Duration) {
	if failed {
		s.scheduler.remoteFailures.Add(1)
		s.registry.mu.Lock()
		s.registry.touch(function).workload.OffloadFailures++
		s.registry.mu.Unlock()
	}
	s.history.add(Invocation{Function: function, Async: async, Remote: true, Failed: failed, Elapsed: elapsed})
}

func (s *Store) RecordDrop(function string, async bool, reason DropReason, elapsed time.Duration) {
	s.scheduler.drops[reason].Add(1)
	s.registry.mu.Lock()
	s.registry.touch(function).workload.Drops++
	s.registry.mu.Unlock()
	s.history.add(Invocation{Function: function, Async: async, Dropped: true, Reason: reason, Elapsed: elapsed})
}

func (s *Store) Scheduling() Scheduling {
	c := &s.scheduler
	v := Scheduling{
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
