package lb

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// Wake is protected by the owning holder's lock. One operation can release
// multiple held requests, each with its own cancellation and deadline.
type Wake struct {
	Triggered, Ready, Failed               uint64
	Waiting, Released, Timeouts, Cancelled uint64
	Started                                time.Time
	operations, holds                      window.Ring[time.Duration]
}

func (w *Wake) Start(now time.Time) {
	w.Triggered++
	w.Started = now
}

func (w *Wake) Finish(now time.Time, ready bool) {
	if w.Started.IsZero() {
		return
	}
	if ready {
		w.Ready++
	} else {
		w.Failed++
	}
	w.operations.Add(now.Sub(w.Started), window.DefaultSize)
	w.Started = time.Time{}
}

func (w *Wake) Release(elapsed time.Duration, ready, cancelled bool) {
	w.Waiting--
	switch {
	case ready:
		w.Released++
	case cancelled:
		w.Cancelled++
	default:
		w.Timeouts++
	}
	w.holds.Add(elapsed, window.DefaultSize)
}

func (w Wake) Clone() Wake {
	w.operations = w.operations.Clone()
	w.holds = w.holds.Clone()
	return w
}

func (w Wake) Durations() (operation, hold window.DurationStats) {
	for _, d := range w.operations.Values() {
		operation.Observe(d)
	}
	for _, d := range w.holds.Values() {
		hold.Observe(d)
	}
	return
}
