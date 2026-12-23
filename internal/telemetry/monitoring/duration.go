// Package monitoring defines the common duration fields of live snapshots.
package monitoring

import (
	"github.com/serverledge-faas/serverledge/internal/stats/window"
	"time"
)

type Duration struct {
	Count         int     `json:"count"`
	PositiveCount int     `json:"positive_count"`
	Sum           float64 `json:"sum_seconds"`
	Mean          float64 `json:"mean_seconds"`
	Min           float64 `json:"min_seconds"`
	Max           float64 `json:"max_seconds"`
}

// Convert all duration fields to seconds while preserving the sample count.
func Seconds(d window.DurationStats) Duration {
	return Duration{Count: d.Count, PositiveCount: d.PositiveCount, Sum: d.Sum.Seconds(), Mean: d.Mean().Seconds(), Min: d.Min.Seconds(), Max: d.Max.Seconds()}
}

// Expose nearest-rank response quantiles in seconds.
func Quantiles(q window.Quantiles) map[string]float64 {
	return map[string]float64{"p50": q.P50.Seconds(), "p90": q.P90.Seconds(), "p95": q.P95.Seconds(), "p99": q.P99.Seconds()}
}

// Timestamp represents an event that has not happened yet as JSON null.
func Timestamp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}
