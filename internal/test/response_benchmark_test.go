package test

import (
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
			store.LocalTimings()
		}
	})
}
