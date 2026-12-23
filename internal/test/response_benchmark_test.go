package test

import (
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	"testing"
	"time"
)

func BenchmarkTimingWindow(b *testing.B) {
	store := worker.NewStore()
	e := worker.Execution{Function: "resize", Success: true}
	for i := range worker.DefaultWindowSize {
		e.Timing.Response = time.Duration(1+(i*137)%worker.DefaultWindowSize) * time.Millisecond
		store.RecordExecution(e)
	}
	b.Run("Record", func(b *testing.B) {
		for b.Loop() {
			store.RecordExecution(e)
		}
	})
	b.Run("Snapshot", func(b *testing.B) {
		for i := range worker.DefaultWindowSize {
			e.Timing.Response = time.Duration(1+(i*137)%worker.DefaultWindowSize) * time.Millisecond
			store.RecordExecution(e)
		}
		for b.Loop() {
			store.RegistrySnapshot()
		}
	})
}

func BenchmarkWorkerLifecycle(b *testing.B) {
	s := worker.NewStore()
	now := time.Now()
	for b.Loop() {
		l := s.RecordCreation("resize", true, now, now, true)
		s.RecordReuse("resize", &l, now)
		l.Idle(now)
		s.RecordRemoval("resize", l, worker.MemoryPressure, now, 128, true)
	}
}

func BenchmarkLBTimingWindow(b *testing.B) {
	var w lbstats.TimingWindow
	sample := lbstats.Timing{Routing: time.Microsecond, WorkerResponse: time.Millisecond}
	for i := range worker.DefaultWindowSize {
		sample.Response = time.Duration(2+(i*137)%worker.DefaultWindowSize) * time.Millisecond
		w.Record(sample)
	}
	b.Run("Snapshot", func(b *testing.B) {
		for b.Loop() {
			w.Snapshot()
		}
	})
	b.Run("Record", func(b *testing.B) {
		for b.Loop() {
			w.Record(sample)
		}
	})
}
