package infracontroller

import "time"

// Snapshot contains the v1 envelope and extensible metric sections.
type Snapshot struct {
	SchemaVersion int       `json:"schema_version"`
	InstanceID    string    `json:"instance_id"`
	NodeID        string    `json:"node_id"`
	Area          string    `json:"area"`
	StartedAt     time.Time `json:"started_at"`
	SampledAt     time.Time `json:"sampled_at"`
	UptimeSeconds float64   `json:"uptime_seconds"`
	RingID        string    `json:"ring_id"`
	Architecture  string    `json:"architecture"`
	Stats         Stats     `json:"stats"`
}

type Pool struct {
	Nodes             map[string]int `json:"nodes"`
	Capacity          map[string]int `json:"capacity"`
	MinCapacity       int            `json:"min_capacity"`
	MaxCapacity       int            `json:"max_capacity"`
	RemainingCapacity int            `json:"remaining_capacity"`
	StateVersion      int64          `json:"state_version"`
}

type Stats struct {
	Pool           *Pool            `json:"pool"`
	Resources      map[string]any   `json:"resources"`
	Nodes          []map[string]any `json:"nodes"`
	Flavors        []map[string]any `json:"flavors"`
	Scaling        map[string]any   `json:"scaling"`
	Commands       map[string]any   `json:"commands"`
	RecentCommands []map[string]any `json:"recent_commands"`
	Lifecycle      map[string]any   `json:"lifecycle"`
	Failures       map[string]int64 `json:"failures"`
	Wake           map[string]any   `json:"wake"`
	Timing         map[string]any   `json:"timing"`
	Observation    map[string]any   `json:"observation"`
}
