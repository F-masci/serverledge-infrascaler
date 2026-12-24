package lb

// ZoneCounters are cumulative for one LB process and shared across all ring reads.
type ZoneCounters struct {
	InstanceID           string `json:"instance_id"`
	UnassignedRejections int64  `json:"unassigned_rejections_total"`
}

// RingTelemetrySnapshot captures the traffic metrics of a single ring over the
// current observation window (matching the traffic fields of RingObservation).
type RingTelemetrySnapshot struct {
	Zone                  *ZoneCounters `json:"zone,omitempty"`
	RingID                string        `json:"ring_id"`
	RecentArrivals        int64         `json:"recent_arrivals"`
	BacklogCount          int64         `json:"backlog_count"`
	IntervalResponseTimeS float64       `json:"interval_response_time_s"`
	IntervalRejections    int64         `json:"interval_rejections"`
	IntervalColdStartRate float64       `json:"interval_cold_start_rate"`
	MABSelectedShare      float64       `json:"mab_selected_share"`
	MABFallbackRate       float64       `json:"mab_fallback_rate"`
	MABFallbackInRate     float64       `json:"mab_fallback_in_rate"`
	WindowDurationS       float64       `json:"window_duration_s"`
}

// ZoneTelemetrySnapshot aggregates snapshots for all known rings at a single timestamp.
type ZoneTelemetrySnapshot struct {
	TimestampS float64                          `json:"timestamp_s"`
	Rings      map[string]RingTelemetrySnapshot `json:"rings"`
}
