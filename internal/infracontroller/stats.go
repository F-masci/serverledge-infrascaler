package infracontroller

import "time"

// ControllerStats is a point-in-time snapshot of the Infra Controller's pool state,
// telemetry, and scaling action counters for live monitoring (e.g. TUI).
type ControllerStats struct {
	ReadyNodes        int
	ProvisioningNodes int
	DrainingNodes     int
	StandbyNodes      int
	RemainingQuota    int
	MinNodes          int
	MaxNodes          int
	AvgCPUUtil        float64
	AvgMemUtil        float64
	StateVersion      int64

	RecentArrivals     int64
	BacklogCount       int64
	IntervalRejections int64
	LastEnergyKWh      float64
	LastAllocCost      float64

	ObserveCount      int64
	HoldCount         int64
	ScaleOutAccepted  int64
	ScaleOutCompleted int64
	ScaleOutFailed    int64
	StandbyResumes    int64
	ScaleInAccepted   int64
	ScaleInSuspended  int64
	ScaleInTerminated int64
	ScaleInFailed     int64
	StandbyExpired    int64
	WakeCount         int64
	RejectedCount     int64

	LastAction   string
	LastActionAt time.Time
}

type controllerMetrics struct {
	observeCount      int64
	holdCount         int64
	scaleOutAccepted  int64
	scaleOutCompleted int64
	scaleOutFailed    int64
	standbyResumes    int64
	scaleInAccepted   int64
	scaleInSuspended  int64
	scaleInTerminated int64
	scaleInFailed     int64
	standbyExpired    int64
	wakeCount         int64
	rejectedCount     int64
	lastEnergyKWh     float64
	lastAllocCost     float64
	lastAction        string
	lastActionAt      time.Time
}

// Stats returns a thread-safe snapshot of the controller's live pool state and action counters.
func (c *Controller) Stats() ControllerStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	ready, prov, drain, standby := c.countsLocked()
	avgCPU, avgMem := c.weightedUtilizationLocked()

	return ControllerStats{
		ReadyNodes:        ready,
		ProvisioningNodes: prov,
		DrainingNodes:     drain,
		StandbyNodes:      standby,
		RemainingQuota:    c.remainingQuotaLocked(),
		MinNodes:          c.cfg.MinNodes,
		MaxNodes:          c.cfg.MaxNodes,
		AvgCPUUtil:        avgCPU,
		AvgMemUtil:        avgMem,
		StateVersion:      c.stateVersion,

		RecentArrivals:     c.lastTelemetry.RecentArrivals,
		BacklogCount:       c.lastTelemetry.BacklogCount,
		IntervalRejections: c.lastTelemetry.IntervalRejections,
		LastEnergyKWh:      c.metrics.lastEnergyKWh,
		LastAllocCost:      c.metrics.lastAllocCost,

		ObserveCount:      c.metrics.observeCount,
		HoldCount:         c.metrics.holdCount,
		ScaleOutAccepted:  c.metrics.scaleOutAccepted,
		ScaleOutCompleted: c.metrics.scaleOutCompleted,
		ScaleOutFailed:    c.metrics.scaleOutFailed,
		StandbyResumes:    c.metrics.standbyResumes,
		ScaleInAccepted:   c.metrics.scaleInAccepted,
		ScaleInSuspended:  c.metrics.scaleInSuspended,
		ScaleInTerminated: c.metrics.scaleInTerminated,
		ScaleInFailed:     c.metrics.scaleInFailed,
		StandbyExpired:    c.metrics.standbyExpired,
		WakeCount:         c.metrics.wakeCount,
		RejectedCount:     c.metrics.rejectedCount,
		LastAction:        c.metrics.lastAction,
		LastActionAt:      c.metrics.lastActionAt,
	}
}
