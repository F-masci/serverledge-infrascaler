package monitoring

import "time"

type Pool struct {
	Memory   *PoolMemory `json:"memory"`
	Function string      `json:"function"`
	Busy     int         `json:"busy"`
	Warm     int         `json:"warm"`
}

// Stats defines the stats object in version 1 of /monitoring.
type Stats struct {
	ResourceUsage       *Usage           `json:"resource_usage"`
	ProfileWindowSize   int              `json:"profile_window_size"`
	LifecycleWindowSize int              `json:"lifecycle_window_size"`
	Lifecycle           Containers       `json:"container_lifecycle"`
	Functions           []Function       `json:"functions"`
	QueueLength         int64            `json:"queue_length"`
	QueueCapacity       int64            `json:"queue_capacity"`
	LocalDecisions      int64            `json:"local_decisions_total"`
	OffloadFailures     int64            `json:"offload_failures_total"`
	DropReasons         map[string]int64 `json:"drops_by_reason_total"`
	SLOEvaluated        int64            `json:"slo_evaluated_total"`
	SLOMet              int64            `json:"slo_met_total"`
	SLOViolated         int64            `json:"slo_violated_total"`
	WindowSize          int              `json:"timing_window_size"`
	Local               []Local          `json:"local_timings"`
	Forwarded           []Forwarding     `json:"forwarding_timings"`
	HTTPReceived        int64            `json:"http_received_total"`
	HTTPAdmitted        int64            `json:"http_admitted_total"`
	DrainRejections     int64            `json:"drain_rejections_total"`
	Draining            bool             `json:"draining"`
	InFlight            int64            `json:"in_flight"`
	UsedCPUs            float64          `json:"cpu_allocated"`
	TotalCPUs           float64          `json:"cpu_total"`
	BusyMemMB           int64            `json:"memory_busy_mb"`
	WarmMemMB           int64            `json:"memory_warm_mb"`
	TotalMemMB          int64            `json:"memory_total_mb"`
	BusyContainers      int              `json:"containers_busy"`
	WarmContainers      int              `json:"containers_warm"`
	SyncSubmissions     int64            `json:"sync_submissions_total"`
	AsyncSubmissions    int64            `json:"async_submissions_total"`
	InvocationsOK       int64            `json:"local_success_total"`
	InvocationsFail     int64            `json:"local_failure_total"`
	WarmStarts          int64            `json:"warm_starts_total"`
	ColdStarts          int64            `json:"cold_starts_total"`
	Drops               int64            `json:"drops_total"`
	Offloads            int64            `json:"offloads_total"`
	Pools               []Pool           `json:"pools"`
}

// Snapshot is the JSON response for GET /monitoring.
type Snapshot struct {
	SchemaVersion int       `json:"schema_version"`
	InstanceID    string    `json:"instance_id"`
	NodeID        string    `json:"node_id"`
	Area          string    `json:"area"`
	MachineTag    string    `json:"machine_tag"`
	Architecture  string    `json:"architecture"`
	StartedAt     time.Time `json:"started_at"`
	SampledAt     time.Time `json:"sampled_at"`
	UptimeSeconds float64   `json:"uptime_seconds"`
	Stats         Stats     `json:"stats"`
}
