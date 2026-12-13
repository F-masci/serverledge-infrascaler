package cost

import (
	"context"
	"sync"
	"time"
)

// HourlyMeter is a per-node model-based Meter that charges a flat hourly rate
// across all occupied lifecycle phases (READY, PROVISIONING, DRAINING).
type HourlyMeter struct {
	CostPerNodeHour float64

	mu           sync.Mutex
	lastSampleAt time.Time
	intervalCost float64
}

// NewHourlyMeter builds a per-node HourlyMeter with the given hourly rate.
func NewHourlyMeter(costPerNodeHour float64) *HourlyMeter {
	return &HourlyMeter{CostPerNodeHour: costPerNodeHour}
}

// HourlyFactory returns a Factory creating independent HourlyMeter instances with costPerNodeHour.
func HourlyFactory(costPerNodeHour float64) Factory {
	return func() Meter {
		return NewHourlyMeter(costPerNodeHour)
	}
}

// NodeCostPerHour returns the hourly monetary cost for the node sample.
func (m *HourlyMeter) NodeCostPerHour(sample NodeSample) float64 {
	if m.CostPerNodeHour <= 0 {
		return 0
	}
	switch sample.State {
	case NodeStateReady, NodeStateProvisioning, NodeStateDraining:
		return m.CostPerNodeHour
	default:
		return 0
	}
}

// Advance integrates the hourly cost model for this node over [lastSampleAt, now].
func (m *HourlyMeter) Advance(now time.Time, sample NodeSample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, sample)
}

// IntervalCost advances the integral up to now and returns the accumulated monetary cost for this node.
func (m *HourlyMeter) IntervalCost(_ context.Context, now time.Time, sample NodeSample, reset bool) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.advanceLocked(now, sample)
	c := m.intervalCost
	if reset {
		m.intervalCost = 0
	}
	return c, nil
}

func (m *HourlyMeter) advanceLocked(now time.Time, sample NodeSample) {
	if m.lastSampleAt.IsZero() {
		m.lastSampleAt = now
		return
	}
	dt := now.Sub(m.lastSampleAt).Seconds()
	if dt <= 0 {
		return
	}
	perHour := m.NodeCostPerHour(sample)
	m.intervalCost += perHour * (dt / 3600.0)
	m.lastSampleAt = now
}
