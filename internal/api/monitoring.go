package api

import (
	"net/http"
	"sort"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

var (
	workerStartedAt  = time.Now().UTC()
	workerInstanceID = shortuuid.New()
)

type MonitoringPool struct {
	Memory   *MonitoringPoolMemory `json:"memory"`
	Function string                `json:"function"`
	Busy     int                   `json:"busy"`
	Warm     int                   `json:"warm"`
}

// MonitoringStats defines the stats object in version 1 of /monitoring.
type MonitoringStats struct {
	ResourceUsage       *MonitoringUsage       `json:"resource_usage"`
	ProfileWindowSize   int                    `json:"profile_window_size"`
	LifecycleWindowSize int                    `json:"lifecycle_window_size"`
	Lifecycle           MonitoringContainers   `json:"container_lifecycle"`
	Functions           []MonitoringFunction   `json:"functions"`
	QueueLength         int64                  `json:"queue_length"`
	QueueCapacity       int64                  `json:"queue_capacity"`
	LocalDecisions      int64                  `json:"local_decisions_total"`
	OffloadFailures     int64                  `json:"offload_failures_total"`
	DropReasons         map[string]int64       `json:"drops_by_reason_total"`
	SLOEvaluated        int64                  `json:"slo_evaluated_total"`
	SLOMet              int64                  `json:"slo_met_total"`
	SLOViolated         int64                  `json:"slo_violated_total"`
	WindowSize          int                    `json:"timing_window_size"`
	Local               []MonitoringLocal      `json:"local_timings"`
	Forwarded           []MonitoringForwarding `json:"forwarding_timings"`
	HTTPReceived        int64                  `json:"http_received_total"`
	HTTPAdmitted        int64                  `json:"http_admitted_total"`
	DrainRejections     int64                  `json:"drain_rejections_total"`
	Draining            bool                   `json:"draining"`
	InFlight            int64                  `json:"in_flight"`
	UsedCPUs            float64                `json:"cpu_allocated"`
	TotalCPUs           float64                `json:"cpu_total"`
	BusyMemMB           int64                  `json:"memory_busy_mb"`
	WarmMemMB           int64                  `json:"memory_warm_mb"`
	TotalMemMB          int64                  `json:"memory_total_mb"`
	BusyContainers      int                    `json:"containers_busy"`
	WarmContainers      int                    `json:"containers_warm"`
	SyncSubmissions     int64                  `json:"sync_submissions_total"`
	AsyncSubmissions    int64                  `json:"async_submissions_total"`
	InvocationsOK       int64                  `json:"local_success_total"`
	InvocationsFail     int64                  `json:"local_failure_total"`
	WarmStarts          int64                  `json:"warm_starts_total"`
	ColdStarts          int64                  `json:"cold_starts_total"`
	Drops               int64                  `json:"drops_total"`
	Offloads            int64                  `json:"offloads_total"`
	Pools               []MonitoringPool       `json:"pools"`
}

// WorkerSnapshot is the JSON response for GET /monitoring.
type WorkerSnapshot struct {
	SchemaVersion int             `json:"schema_version"`
	InstanceID    string          `json:"instance_id"`
	NodeID        string          `json:"node_id"`
	Area          string          `json:"area"`
	MachineTag    string          `json:"machine_tag"`
	Architecture  string          `json:"architecture"`
	StartedAt     time.Time       `json:"started_at"`
	SampledAt     time.Time       `json:"sampled_at"`
	UptimeSeconds float64         `json:"uptime_seconds"`
	Stats         MonitoringStats `json:"stats"`
}

// GetMonitoring returns the current worker snapshot.
func GetMonitoring(c echo.Context) error {
	id := node.LocalNode
	stats := monitoringStats(node.Stats())
	now := time.Now().UTC()
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, WorkerSnapshot{
		SchemaVersion: 1,
		InstanceID:    workerInstanceID,
		NodeID:        id.Key,
		Area:          id.Area,
		MachineTag:    id.MachineTag,
		Architecture:  id.Arch,
		StartedAt:     workerStartedAt,
		SampledAt:     now,
		UptimeSeconds: now.Sub(workerStartedAt).Seconds(),
		Stats:         stats,
	})
}

func monitoringStats(s worker.RuntimeStats) MonitoringStats {
	usage := worker.Default.Usage()
	pools := make([]MonitoringPool, len(s.Containers.Pools))
	for i, p := range s.Containers.Pools {
		pools[i] = MonitoringPool{Function: p.Function, Busy: p.Busy, Warm: p.Warm}
		if usage != nil {
			if m, ok := usage.Pools[p.Function]; ok {
				memory := monitoringPoolMemory(m)
				pools[i].Memory = &memory
			}
		}
	}
	registry := worker.Default.RegistrySnapshot()
	v := MonitoringStats{
		ResourceUsage: monitoringUsage(usage), ProfileWindowSize: registry.ProfileWindowSize,
		LifecycleWindowSize: registry.LifecycleWindowSize,
		Lifecycle:           monitoringContainers(registry.Containers),
		Functions:           make([]MonitoringFunction, 0, len(registry.Functions)),
		QueueLength:         s.Scheduling.QueueLength, QueueCapacity: s.Scheduling.QueueCapacity,
		LocalDecisions: s.Scheduling.LocalDecisions, OffloadFailures: s.Scheduling.OffloadFailures,
		DropReasons: map[string]int64{
			"insufficient_resources":   s.Scheduling.DropReasons[worker.InsufficientResources],
			"unsupported_architecture": s.Scheduling.DropReasons[worker.UnsupportedArchitecture],
			"queue_full":               s.Scheduling.DropReasons[worker.QueueFull],
			"container_error":          s.Scheduling.DropReasons[worker.ContainerError],
			"no_offload_target":        s.Scheduling.DropReasons[worker.NoOffloadTarget],
			"offloading_disabled":      s.Scheduling.DropReasons[worker.OffloadingDisabled],
		},
		SLOEvaluated: s.Executions.SLOMet + s.Executions.SLOViolated, SLOMet: s.Executions.SLOMet, SLOViolated: s.Executions.SLOViolated,
		WindowSize:       registry.WindowSize,
		HTTPReceived:     s.Admission.HTTPReceived,
		HTTPAdmitted:     s.Admission.HTTPAdmitted,
		DrainRejections:  s.Admission.DrainRejections,
		Draining:         s.Admission.Draining,
		InFlight:         s.Admission.InFlight,
		UsedCPUs:         s.Resources.UsedCPUs,
		TotalCPUs:        s.Resources.TotalCPUs,
		BusyMemMB:        s.Resources.BusyMemMB,
		WarmMemMB:        s.Resources.WarmMemMB,
		TotalMemMB:       s.Resources.TotalMemMB,
		BusyContainers:   s.Containers.BusyContainers,
		WarmContainers:   s.Containers.WarmContainers,
		SyncSubmissions:  s.Scheduling.SyncSubmissions,
		AsyncSubmissions: s.Scheduling.AsyncSubmissions,
		Drops:            s.Scheduling.Drops,
		Offloads:         s.Scheduling.Offloads,
		InvocationsOK:    s.Executions.InvocationsOK,
		InvocationsFail:  s.Executions.InvocationsFail,
		WarmStarts:       s.Executions.WarmStarts,
		ColdStarts:       s.Executions.ColdStarts,
		Pools:            pools,
	}
	for _, f := range registry.Functions {
		w := f.Workload
		v.Functions = append(v.Functions, MonitoringFunction{
			Function: f.Name, Generation: f.Generation, Profile: monitoringProfile(f.Profile),
			Workload: MonitoringWorkload{
				Submissions: w.Submissions, Successes: w.Successes, Failures: w.Failures,
				WarmStarts: w.WarmStarts, ColdStarts: w.ColdStarts, Drops: w.Drops,
				Offloads: w.Offloads, OffloadFailures: w.OffloadFailures,
			},
			Containers: monitoringContainers(f.Containers),
		})
	}
	local := registry.Local
	v.Local = make([]MonitoringLocal, 0, len(local))
	for key, t := range local {
		q := t.ResponseQuantiles
		v.Local = append(v.Local, MonitoringLocal{
			Function: key.Function, Async: key.Async, Warm: key.Warm,
			Response: monitoringDuration(t.Response), Dispatch: monitoringDuration(t.Dispatch),
			Queue: monitoringDuration(t.Queue), Preparation: monitoringDuration(t.Preparation),
			Execution: monitoringDuration(t.Execution), RetryBackoff: monitoringDuration(t.RetryBackoff), Overhead: monitoringDuration(t.Overhead),
			ResponseQuantiles: map[string]float64{"p50": q.P50.Seconds(), "p90": q.P90.Seconds(), "p95": q.P95.Seconds(), "p99": q.P99.Seconds()},
			SLOEvaluated:      t.SLOMet + t.SLOViolated, SLOMet: t.SLOMet, SLOViolated: t.SLOViolated,
		})
	}
	sort.Slice(v.Local, func(i, j int) bool {
		a, b := v.Local[i], v.Local[j]
		if a.Function != b.Function {
			return a.Function < b.Function
		}
		if a.Async != b.Async {
			return !a.Async
		}
		return !a.Warm && b.Warm
	})
	remote := registry.Forwarded
	v.Forwarded = make([]MonitoringForwarding, 0, len(remote))
	for key, t := range remote {
		v.Forwarded = append(v.Forwarded, MonitoringForwarding{Function: key.Function, Async: key.Async, RoundTrip: monitoringDuration(t)})
	}
	sort.Slice(v.Forwarded, func(i, j int) bool {
		a, b := v.Forwarded[i], v.Forwarded[j]
		if a.Function != b.Function {
			return a.Function < b.Function
		}
		return !a.Async && b.Async
	})
	return v
}

type MonitoringDuration struct {
	Count         int     `json:"count"`
	PositiveCount int     `json:"positive_count"`
	Sum           float64 `json:"sum_seconds"`
	Mean          float64 `json:"mean_seconds"`
	Min           float64 `json:"min_seconds"`
	Max           float64 `json:"max_seconds"`
}

func monitoringDuration(d worker.DurationStats) MonitoringDuration {
	return MonitoringDuration{Count: d.Count, PositiveCount: d.PositiveCount, Sum: d.Sum.Seconds(), Mean: d.Mean().Seconds(), Min: d.Min.Seconds(), Max: d.Max.Seconds()}
}

type MonitoringLocal struct {
	Function          string             `json:"function"`
	Async             bool               `json:"async"`
	Warm              bool               `json:"warm"`
	Response          MonitoringDuration `json:"response"`
	Dispatch          MonitoringDuration `json:"dispatch"`
	Queue             MonitoringDuration `json:"queue"`
	Preparation       MonitoringDuration `json:"preparation"`
	Execution         MonitoringDuration `json:"execution"`
	RetryBackoff      MonitoringDuration `json:"retry_backoff"`
	Overhead          MonitoringDuration `json:"overhead"`
	ResponseQuantiles map[string]float64 `json:"response_quantiles_seconds"`
	SLOEvaluated      int                `json:"slo_evaluated"`
	SLOMet            int                `json:"slo_met"`
	SLOViolated       int                `json:"slo_violated"`
}

type MonitoringForwarding struct {
	Function  string             `json:"function"`
	Async     bool               `json:"async"`
	RoundTrip MonitoringDuration `json:"round_trip"`
}
