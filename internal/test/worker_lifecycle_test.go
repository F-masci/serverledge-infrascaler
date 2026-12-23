package test

import (
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

func TestWorkerContainerLifecycle(t *testing.T) {
	s := worker.NewStoreWithWindows(8, 2)
	at := func(n int) time.Time { return time.Unix(int64(n), 0) }
	s.RecordPrewarm("a", 2)
	l := s.RecordCreation("a", true, at(0), at(1), true)
	s.RecordReuse("a", &l, at(3))
	s.RecordReuse("a", &l, at(4)) // concurrent, still busy
	l.Idle(at(7))
	s.RecordRemoval("a", l, worker.MemoryPressure, at(9), 128, false)
	s.RecordRemoval("a", l, worker.MemoryPressure, at(11), 128, true)
	v := s.RegistrySnapshot()
	c := v.Containers
	if c != v.Functions[0].Containers || c.PrewarmUsed != 1 || c.PrewarmUsedDestroyed != 1 || c.FirstUse.Sum != 2*time.Second || c.Lifetime.Sum != 10*time.Second || c.Idle.Sum != 6*time.Second || c.Busy.Sum != 4*time.Second || c.Utilization() != 0.4 || c.Reuses.Sum != 1 || c.Invocations.Sum != 2 || c.EvictedMB != 128 || c.DestructionFailures != 1 || c.IdleAtEviction.Sum != 4*time.Second {
		t.Fatalf("unexpected lifecycle %+v", c)
	}
	unused := s.RecordCreation("a", true, at(12), at(13), true)
	s.RecordRemoval("a", unused, worker.MemoryPressure, at(17), 32, true)
	cold := s.RecordCreation("a", false, at(18), at(19), true)
	s.RecordRemoval("a", cold, worker.NodeShutdown, at(21), 0, true)
	c = s.RegistrySnapshot().Containers
	if c.Lifetime.Count != 2 || c.Lifetime.Sum != 6*time.Second || c.Idle.Sum != 4*time.Second || c.PrewarmUnused != 1 || c.EvictedUnused != 1 || c.InvocationsAtEviction.Sum != 2 || c.Shutdown != 1 {
		t.Fatalf("window did not rotate: %+v", c)
	}
}

func TestWorkerFunctionGeneration(t *testing.T) {
	s := worker.NewStoreWithWindows(8, 1)
	s.RecordSubmission("a", false)
	s.RecordExecution(worker.Execution{Function: "a", Success: true, Timing: worker.LocalTiming{Response: time.Millisecond}})
	s.RecordExecution(worker.Execution{Function: "a", Warm: true})
	s.RecordOffload("a")
	s.RecordOffloadResult("a", false, true, time.Second)
	s.RecordDrop("a", false, worker.QueueFull, time.Second)
	s.RecordCreation("a", false, time.Time{}, time.Time{}, false)
	first := s.RegistrySnapshot().Functions[0]
	if first.Workload != (worker.Workload{Submissions: 1, Successes: 1, Failures: 1, WarmStarts: 1, ColdStarts: 1, Drops: 1, Offloads: 1, OffloadFailures: 1}) || first.Containers.CreationFailures != 1 {
		t.Fatal(first)
	}
	s.RecordPrewarm("b", 1)
	s.RecordSubmission("a", true)
	v := s.RegistrySnapshot()
	if len(v.Functions) != 1 || v.Functions[0].Generation == first.Generation || v.Functions[0].Workload != (worker.Workload{Submissions: 1}) || v.Functions[0].Containers.CreationFailures != 0 || v.Containers.CreationFailures != 1 || len(v.Local) != 0 {
		t.Fatal(v)
	}
}
