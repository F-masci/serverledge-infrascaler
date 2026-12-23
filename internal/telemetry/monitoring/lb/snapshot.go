package lb

import "time"

// Snapshot contains the v1 envelope and extensible metric sections.
type Snapshot struct {
	SchemaVersion     int       `json:"schema_version"`
	InstanceID        string    `json:"instance_id"`
	NodeID            string    `json:"node_id"`
	Area              string    `json:"area"`
	StartedAt         time.Time `json:"started_at"`
	SampledAt         time.Time `json:"sampled_at"`
	UptimeSeconds     float64   `json:"uptime_seconds"`
	RoutingPolicy     string    `json:"routing_policy"`
	ArchitectureAware bool      `json:"architecture_aware"`
	MABEnabled        bool      `json:"mab_enabled"`
	WakeEnabled       bool      `json:"wake_enabled"`
	Stats             Stats     `json:"stats"`
}

type Traffic struct {
	ReceivedTotal            int64            `json:"received_total"`
	NonInvokeTotal           int64            `json:"non_invoke_total"`
	ForwardedTotal           int64            `json:"forwarded_total"`
	CompletedTotal           int64            `json:"completed_total"`
	Pending                  int64            `json:"pending"`
	InFlight                 int64            `json:"in_flight"`
	WaitingWake              int64            `json:"waiting_wake"`
	SyncSuccessTotal         int64            `json:"sync_success_total"`
	AsyncAcceptedTotal       int64            `json:"async_accepted_total"`
	UnclassifiedSuccessTotal int64            `json:"unclassified_success_total"`
	WarmStartsTotal          int64            `json:"warm_starts_total"`
	ColdStartsTotal          int64            `json:"cold_starts_total"`
	CancelledTotal           int64            `json:"cancelled_total"`
	ResponsesTotal           map[string]int64 `json:"responses_total"`
}

type Stats struct {
	Rings                          []map[string]any `json:"rings"`
	Targets                        []map[string]any `json:"targets"`
	Functions                      []map[string]any `json:"functions"`
	FunctionLimit                  int              `json:"function_limit"`
	UntrackedFunctionRequestsTotal uint64           `json:"untracked_function_requests_total"`
	Recent                         []map[string]any `json:"recent"`
	MAB                            map[string]any   `json:"mab"`
	Timing                         map[string]any   `json:"timing"`
	Topology                       map[string]any   `json:"topology"`
	Traffic                        *Traffic         `json:"traffic"`
	Rejections                     map[string]any   `json:"rejections"`
	Errors                         map[string]any   `json:"errors"`
	Routing                        map[string]any   `json:"routing"`
}
