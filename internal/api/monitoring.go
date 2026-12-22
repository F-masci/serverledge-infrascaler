package api

import (
	"net/http"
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
	Function string `json:"function"`
	Busy     int    `json:"busy"`
	Warm     int    `json:"warm"`
}

// MonitoringStats defines the stats object in version 1 of /monitoring.
type MonitoringStats struct {
	HTTPReceived     int64            `json:"http_received_total"`
	HTTPAdmitted     int64            `json:"http_admitted_total"`
	DrainRejections  int64            `json:"drain_rejections_total"`
	Draining         bool             `json:"draining"`
	InFlight         int64            `json:"in_flight"`
	UsedCPUs         float64          `json:"cpu_allocated"`
	TotalCPUs        float64          `json:"cpu_total"`
	BusyMemMB        int64            `json:"memory_busy_mb"`
	WarmMemMB        int64            `json:"memory_warm_mb"`
	TotalMemMB       int64            `json:"memory_total_mb"`
	BusyContainers   int              `json:"containers_busy"`
	WarmContainers   int              `json:"containers_warm"`
	SyncSubmissions  int64            `json:"sync_submissions_total"`
	AsyncSubmissions int64            `json:"async_submissions_total"`
	InvocationsOK    int64            `json:"local_success_total"`
	InvocationsFail  int64            `json:"local_failure_total"`
	WarmStarts       int64            `json:"warm_starts_total"`
	ColdStarts       int64            `json:"cold_starts_total"`
	Drops            int64            `json:"drops_total"`
	Offloads         int64            `json:"offloads_total"`
	Pools            []MonitoringPool `json:"pools"`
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
	stats := node.Stats()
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
		Stats:         monitoringStats(stats),
	})
}

func monitoringStats(s worker.RuntimeStats) MonitoringStats {
	pools := make([]MonitoringPool, len(s.Containers.Pools))
	for i, p := range s.Containers.Pools {
		pools[i] = MonitoringPool{Function: p.Function, Busy: p.Busy, Warm: p.Warm}
	}
	return MonitoringStats{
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
}
