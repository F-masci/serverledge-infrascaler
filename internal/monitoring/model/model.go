// Package model defines area-scoped views for the monitoring dashboard.
package model

import (
	"encoding/json"
	"time"

	worker "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

type Kind string

const (
	Worker Kind = "workers"
	LB     Kind = "load-balancers"
	ZC     Kind = "zone-controllers"
	IC     Kind = "controllers"
)

type Target struct {
	Kind   Kind   `json:"kind"`
	ID     string `json:"id"`
	Ring   string `json:"ring"`
	Arch   string `json:"architecture"`
	Flavor string `json:"flavor,omitempty"`
	URL    string `json:"-"`
}

// Scope an identifier to its component kind within the zone.
func (t Target) Key() string { return string(t.Kind) + "/" + t.ID }

type Sample struct {
	MissingOutcomes                 bool
	Instance                        string
	At                              time.Time
	Body                            json.RawMessage
	Worker                          *worker.Stats
	Ingress                         uint64
	LocalRejected, UpstreamRejected uint64
	LBErrors                        uint64
	Received                        time.Time
	WithTiming                      map[string]bool
}

type Metrics struct {
	CPU         float64  `json:"cpu_allocated"`
	CPUs        float64  `json:"cpu_total"`
	Memory      int64    `json:"memory_allocated_mb"`
	BusyMB      int64    `json:"memory_busy_mb,omitempty"`
	WarmMB      int64    `json:"memory_warm_mb,omitempty"`
	FreeMB      int64    `json:"memory_free_mb,omitempty"`
	AvailableMB int64    `json:"memory_available_mb,omitempty"`
	HostUsed    uint64   `json:"host_used_bytes,omitempty"`
	HostTotal   uint64   `json:"host_total_bytes,omitempty"`
	MemoryTotal int64    `json:"memory_total_mb"`
	Busy        int      `json:"busy"`
	Warm        int      `json:"warm"`
	Queue       int64    `json:"queue"`
	Flight      int64    `json:"in_flight"`
	Usage       *float64 `json:"cpu_usage"`
	Cores       int      `json:"cores"`
	Draining    bool     `json:"draining,omitempty"`
}

// Counts are deltas, never samples of rates. Only window summaries are serialized.
type Counts struct {
	Decisions  int64 `json:"decisions"`
	Executions int64 `json:"executions"`
	Errors     int64 `json:"errors"`
	Drops      int64 `json:"drops"`
	Cold       int64 `json:"cold"`
	Warm       int64 `json:"warm"`
	Evaluated  int64 `json:"evaluated"`
	Violations int64 `json:"violations"`
}
type Quality struct {
	Window float64 `json:"window_seconds"`
	Counts
	Seconds   float64  `json:"seconds"`
	Partial   bool     `json:"partial"`
	Failure   *float64 `json:"failure_ratio"`
	Drop      *float64 `json:"drop_ratio"`
	ColdStart *float64 `json:"cold_ratio"`
	SLO       *float64 `json:"violation_ratio"`
}

type Rates struct {
	Delta Counts `json:"-"`

	Executions float64 `json:"executions"`
	Errors     float64 `json:"errors"`
	Cold       float64 `json:"cold"`
	Warm       float64 `json:"warm"`
	Drops      float64 `json:"drops"`
	Offloads   float64 `json:"offloads"`
	Violations float64 `json:"violations"`
	Evaluated  float64 `json:"evaluated"`
}

type Point struct {
	At time.Time `json:"at"`
	Metrics
	Rates            *Rates    `json:"rates"`
	Ingress          *float64  `json:"ingress"`
	LocalRejected    *float64  `json:"local_rejections,omitempty"`
	UpstreamRejected *float64  `json:"upstream_rejections,omitempty"`
	Rejected         *float64  `json:"rejections,omitempty"`
	LBErrors         *float64  `json:"lb_errors,omitempty"`
	Sources          *Coverage `json:"coverage,omitempty"`
}

type Component struct {
	Target
	Span       float64    `json:"sample_interval_seconds,omitempty"`
	State      string     `json:"state"`
	Instance   string     `json:"instance_id,omitempty"`
	Discovered time.Time  `json:"discovered_at"`
	Attempt    *time.Time `json:"last_attempt_at"`
	Success    *time.Time `json:"last_success_at"`
	Failure    *time.Time `json:"last_failure_at"`
	Failures   int        `json:"consecutive_failures"`
	LastError  string     `json:"error,omitempty"`
	Point
}

type Zone struct {
	Point
	Coverage
	Quality Quality `json:"quality"`
}

type Coverage struct {
	OutcomeSources int     `json:"outcomes_reporting,omitempty"`
	Status         string  `json:"status"`
	KnownCPUs      float64 `json:"known_cpu,omitempty"`
	Stale          int     `json:"stale,omitempty"`
	HostMemory     int     `json:"memory_reporting,omitempty"`
	Balancers      int     `json:"balancers,omitempty"`
	IngressSources int     `json:"ingress_reporting,omitempty"`
	Workers        int     `json:"workers"`
	Online         int     `json:"online"`
	Measured       int     `json:"measured"`
	Reporting      int     `json:"reporting_rates"`
}

type Event struct {
	Time  time.Time `json:"time"`
	Key   string    `json:"component"`
	State string    `json:"state"`
}

type Round struct {
	Duration float64 `json:"round_duration_seconds"`
	Overrun  bool    `json:"round_overrun"`
	Targets  int     `json:"targets_total"`
	Failed   int     `json:"targets_failed"`
}
type View struct {
	Instance    string      `json:"instance_id"`
	Round       Round       `json:"collection"`
	Area        string      `json:"area"`
	Revision    uint64      `json:"revision"`
	DiscoveryOK bool        `json:"discovery_ok"`
	Retention   float64     `json:"history_seconds"`
	Interval    float64     `json:"interval_seconds"`
	Zone        Zone        `json:"zone"`
	Components  []Component `json:"components"`
	History     []Point     `json:"history"`
	Events      []Event     `json:"events"`
}

type Function struct {
	Reporting  int      `json:"reporting"`
	Timing     int      `json:"with_timing"`
	Name       string   `json:"name"`
	Workers    int      `json:"workers"`
	Executions *float64 `json:"executions"`
}

type FunctionPoint struct {
	Workers    int       `json:"workers"`
	Reporting  int       `json:"reporting"`
	At         time.Time `json:"at"`
	Executions *float64  `json:"executions"`
}

// Merge interval counts before computing ratios, so busy sources retain their weight.
func (c *Counts) Add(d Counts) {
	c.Executions += d.Executions
	c.Decisions += d.Decisions
	c.Errors += d.Errors
	c.Drops += d.Drops
	c.Cold += d.Cold
	c.Warm += d.Warm
	c.Evaluated += d.Evaluated
	c.Violations += d.Violations
}
