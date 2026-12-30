package worker

import (
	"time"

	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

type Pool struct {
	Memory   *PoolMemory `json:"memory"`
	Function string      `json:"function"`
	Busy     int         `json:"busy"`
	Warm     int         `json:"warm"`
}

type Invocation struct {
	Finished time.Time `json:"finished_at"`
	Function string    `json:"function"`
	Async    bool      `json:"async"`
	Route    string    `json:"route"`
	Result   string    `json:"result"`
	Elapsed  float64   `json:"elapsed_seconds"`
	SLOMet   *bool     `json:"slo_met,omitempty"`
}

// Stats defines the stats object in version 1 of /monitoring.
type Stats struct {
	OffloadsByArea      map[string]uint64 `json:"offloads_by_area_total"`
	AcceptedCold        int64             `json:"accepted_cold_total"`
	Recent              []Invocation      `json:"recent,omitempty"`
	ResourceUsage       *Usage            `json:"resource_usage"`
	Power               *Power            `json:"power,omitempty"`
	ProfileWindowSize   int               `json:"profile_window_size"`
	LifecycleWindowSize int               `json:"lifecycle_window_size"`
	Lifecycle           Containers        `json:"container_lifecycle"`
	Functions           []Function        `json:"functions"`
	QueueLength         int64             `json:"queue_length"`
	QueueCapacity       int64             `json:"queue_capacity"`
	LocalDecisions      int64             `json:"local_decisions_total"`
	OffloadFailures     int64             `json:"offload_failures_total"`
	DropReasons         map[string]int64  `json:"drops_by_reason_total"`
	SLOEvaluated        int64             `json:"slo_evaluated_total"`
	SLOMet              int64             `json:"slo_met_total"`
	SLOViolated         int64             `json:"slo_violated_total"`
	WindowSize          int               `json:"timing_window_size"`
	Local               []Local           `json:"local_timings"`
	Forwarded           []Forwarding      `json:"forwarding_timings"`
	HTTPReceived        int64             `json:"http_received_total"`
	HTTPAdmitted        int64             `json:"http_admitted_total"`
	DrainRejections     int64             `json:"drain_rejections_total"`
	Draining            bool              `json:"draining"`
	InFlight            int64             `json:"in_flight"`
	UsedCPUs            float64           `json:"cpu_allocated"`
	TotalCPUs           float64           `json:"cpu_total"`
	BusyMemMB           int64             `json:"memory_busy_mb"`
	WarmMemMB           int64             `json:"memory_warm_mb"`
	TotalMemMB          int64             `json:"memory_total_mb"`
	BusyContainers      int               `json:"containers_busy"`
	WarmContainers      int               `json:"containers_warm"`
	SyncSubmissions     int64             `json:"sync_submissions_total"`
	AsyncSubmissions    int64             `json:"async_submissions_total"`
	InvocationsOK       int64             `json:"local_success_total"`
	InvocationsFail     int64             `json:"local_failure_total"`
	WarmStarts          int64             `json:"warm_starts_total"`
	ColdStarts          int64             `json:"cold_starts_total"`
	Drops               int64             `json:"drops_total"`
	Offloads            int64             `json:"offloads_total"`
	Pools               []Pool            `json:"pools"`
}

// Configuration identifies the worker settings relevant to calibration.
type Configuration struct {
	ForceCold  bool     `json:"force_cold"`
	Expiration int      `json:"container_expiration_s"`
	Cleanup    int      `json:"cleanup_interval_s"`
	Policy     string   `json:"scheduling_policy"`
	Profiling  bool     `json:"profiling_enabled"`
	Runtimes   []string `json:"runtimes"`
	Version    string   `json:"version"`
}

// Snapshot is the JSON response for GET /monitoring.
type Snapshot struct {
	Configuration *Configuration `json:"configuration,omitempty"`
	SchemaVersion int            `json:"schema_version"`
	InstanceID    string         `json:"instance_id"`
	NodeID        string         `json:"node_id"`
	Area          string         `json:"area"`
	MachineTag    string         `json:"machine_tag"`
	Architecture  string         `json:"architecture"`
	StartedAt     time.Time      `json:"started_at"`
	SampledAt     time.Time      `json:"sampled_at"`
	UptimeSeconds float64        `json:"uptime_seconds"`
	Stats         Stats          `json:"stats"`
}

type DockerTiming struct {
	Create     shared.Duration `json:"create"`
	CodeCopy   shared.Duration `json:"code_copy"`
	Start      shared.Duration `json:"start"`
	ImagePulls int             `json:"image_pulls"`
}

type Local struct {
	CumulativeExecution shared.Duration    `json:"execution_cumulative"`
	Docker              *DockerTiming      `json:"docker,omitempty"`
	Function            string             `json:"function"`
	Async               bool               `json:"async"`
	Warm                bool               `json:"warm"`
	Response            shared.Duration    `json:"response"`
	Dispatch            shared.Duration    `json:"dispatch"`
	Queue               shared.Duration    `json:"queue"`
	Preparation         shared.Duration    `json:"preparation"`
	Execution           shared.Duration    `json:"execution"`
	RetryBackoff        shared.Duration    `json:"retry_backoff"`
	Overhead            shared.Duration    `json:"overhead"`
	ResponseQuantiles   map[string]float64 `json:"response_quantiles_seconds"`
	SLOEvaluated        int                `json:"slo_evaluated"`
	SLOMet              int                `json:"slo_met"`
	SLOViolated         int                `json:"slo_violated"`
}

type Forwarding struct {
	Function  string          `json:"function"`
	Async     bool            `json:"async"`
	RoundTrip shared.Duration `json:"round_trip"`
}

type Usage struct {
	SampledAt    time.Time  `json:"sampled_at"`
	IntervalMS   int64      `json:"interval_ms"`
	CollectionMS float64    `json:"collection_ms"`
	Stale        bool       `json:"stale"`
	Errors       int        `json:"errors"`
	DockerReads  int        `json:"docker_reads"`
	CPU          *CPU       `json:"cpu"`
	Memory       *Memory    `json:"memory"`
	LoadAverage  []float64  `json:"load_average"`
	Containers   PoolMemory `json:"containers"`
}

type CPU struct {
	Cores           int     `json:"logical_cpus"`
	IntervalSeconds float64 `json:"interval_seconds"`
	Busy            float64 `json:"usage_ratio"`
	User            float64 `json:"user_ratio"`
	System          float64 `json:"system_ratio"`
	IOWait          float64 `json:"iowait_ratio"`
}

type Memory struct {
	Total     uint64 `json:"total_bytes"`
	Available uint64 `json:"available_bytes"`
	Used      uint64 `json:"used_bytes"`
}

type PowerBreakdown struct {
	BaseWatts   float64 `json:"base_watts,omitempty"`
	CPUWatts    float64 `json:"cpu_watts,omitempty"`
	MemoryWatts float64 `json:"memory_watts,omitempty"`
	IOWatts     float64 `json:"io_watts,omitempty"`
}

type Power struct {
	Available    bool            `json:"available"`
	Method       string          `json:"method"`
	Profile      string          `json:"profile,omitempty"`
	PowerWatts   float64         `json:"power_watts"`
	EnergyJoules float64         `json:"energy_joules"`
	EnergyKWh    float64         `json:"energy_kwh"`
	PUE          float64         `json:"pue"`
	Breakdown    *PowerBreakdown `json:"breakdown,omitempty"`
	SampledAt    time.Time       `json:"sampled_at"`
	Error        string          `json:"error,omitempty"`
}

type PoolMemory struct {
	Busy MemoryGroup `json:"busy"`
	Warm MemoryGroup `json:"warm"`
}

type MemoryGroup struct {
	Containers int        `json:"containers"`
	Measured   int        `json:"measured"`
	Bytes      *uint64    `json:"measured_bytes"`
	Oldest     *time.Time `json:"oldest_sample_at"`
}

type Profile struct {
	Valid      uint64          `json:"valid_total"`
	Invalid    uint64          `json:"invalid_total"`
	User       shared.Duration `json:"cpu_user"`
	Kernel     shared.Duration `json:"cpu_kernel"`
	Overhead   shared.Duration `json:"container_profiling_overhead"`
	PageFaults Count           `json:"page_faults"`
	Cores      float64         `json:"mean_cpu_cores"`
	Efficiency float64         `json:"mean_cpu_efficiency_ratio"`
}

type Function struct {
	Profile    *Profile   `json:"resource_profile,omitempty"`
	Function   string     `json:"function"`
	Generation uint64     `json:"generation"`
	Workload   Workload   `json:"workload"`
	Containers Containers `json:"containers"`
}

type Workload struct {
	Accepted        uint64 `json:"accepted_total"`
	AcceptedCold    uint64 `json:"accepted_cold_total"`
	Submissions     uint64 `json:"submissions_total"`
	Successes       uint64 `json:"local_success_total"`
	Failures        uint64 `json:"local_failure_total"`
	WarmStarts      uint64 `json:"warm_starts_total"`
	ColdStarts      uint64 `json:"cold_starts_total"`
	Drops           uint64 `json:"drops_total"`
	Offloads        uint64 `json:"offloads_total"`
	OffloadFailures uint64 `json:"offload_failures_total"`
}

type Count struct {
	Count int     `json:"count"`
	Sum   uint64  `json:"sum"`
	Min   uint64  `json:"min"`
	Max   uint64  `json:"max"`
	Mean  float64 `json:"mean"`
}

type Containers struct {
	Utilization           float64         `json:"utilization_ratio"`
	PrewarmEffectiveness  *float64        `json:"prewarm_effectiveness_ratio"`
	Created               uint64          `json:"created_total"`
	ColdCreated           uint64          `json:"cold_created_total"`
	PrewarmCreated        uint64          `json:"prewarm_created_total"`
	CreationFailures      uint64          `json:"creation_failures_total"`
	Destroyed             uint64          `json:"destroyed_total"`
	DestructionFailures   uint64          `json:"destruction_failures_total"`
	Expired               uint64          `json:"expired_total"`
	Evicted               uint64          `json:"evicted_total"`
	Removed               uint64          `json:"removed_total"`
	Shutdown              uint64          `json:"shutdown_total"`
	PrewarmRequested      uint64          `json:"prewarm_requested_total"`
	PrewarmFailures       uint64          `json:"prewarm_failures_total"`
	PrewarmUsed           uint64          `json:"prewarm_used_total"`
	PrewarmUsedDestroyed  uint64          `json:"prewarm_used_destroyed_total"`
	PrewarmUnused         uint64          `json:"prewarm_unused_total"`
	EvictedMB             uint64          `json:"evicted_mb_total"`
	EvictedUnused         uint64          `json:"evicted_unused_total"`
	Creation              shared.Duration `json:"creation_time"`
	FirstUse              shared.Duration `json:"time_to_first_use"`
	Lifetime              shared.Duration `json:"lifetime"`
	Idle                  shared.Duration `json:"idle_time"`
	Busy                  shared.Duration `json:"busy_time"`
	IdleAtEviction        shared.Duration `json:"idle_at_eviction"`
	Invocations           Count           `json:"invocations_per_container"`
	Reuses                Count           `json:"reuses_per_container"`
	InvocationsAtEviction Count           `json:"invocations_at_eviction"`
}
