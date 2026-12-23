package store

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
)

type qualityBucket struct {
	at      time.Time
	counts  model.Counts
	partial bool
}

// Count each observed delta once, by publication time. A quiet interval
// contributes zero observations rather than a zero-valued percentage.
func (s *Store) recentQuality(now time.Time) model.Quality {
	q := model.Quality{Seconds: time.Minute.Seconds()}
	for _, b := range s.quality.Values() {
		if now.Sub(b.at) >= time.Minute {
			continue
		}
		q.Add(b.counts)
		q.Partial = q.Partial || b.partial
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
	return q
}
