package store

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
)

type qualityBucket struct {
	start, at time.Time
	counts    model.Counts
	partial   bool
}

// Count each observed delta once, by publication time. A quiet interval
// contributes zero observations rather than a zero-valued percentage.
func (s *Store) recentQuality(now time.Time) model.Quality {
	q := model.Quality{Window: time.Minute.Seconds()}
	cutoff := now.Add(-time.Minute)
	var observed time.Duration
	for _, b := range s.quality.Values() {
		if now.Sub(b.at) >= time.Minute {
			continue
		}
		// Only intervals with valid worker deltas contribute duration.
		if !b.start.IsZero() {
			start := b.start
			if start.Before(cutoff) {
				start = cutoff
			}
			observed += b.at.Sub(start)
		}
		q.Add(b.counts)
		q.Partial = q.Partial || b.partial
	}
	q.Seconds = observed.Seconds()
	if observed < time.Minute {
		q.Partial = true
	}
	ratio := func(n, d int64) *float64 {
		if d <= 0 {
			return nil
		}
		v := float64(n) / float64(d)
		return &v
	}
	q.ColdStart = ratio(q.Cold, q.Cold+q.Warm)
	q.SLO = ratio(q.Violations, q.Evaluated)
	q.Failure = ratio(q.Errors, q.Executions)
	q.Drop = ratio(q.Drops, q.Decisions)
	return q
}
