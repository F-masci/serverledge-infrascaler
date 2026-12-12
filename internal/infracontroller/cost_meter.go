package infracontroller

import (
	"context"
	"sync"
	"time"
)

// NodeCostSample captures the point-in-time lifecycle state of a managed node
// needed by a CostMeter to compute or retrieve its monetary allocation cost.
type NodeCostSample struct {
	NodeName   string
	ProviderID string
	State      NodeState
}

// CostMeter abstracts the infrastructural monetary cost accounting subsystem for a ring
// (e.g., flat hourly node tariff, tiered pricing across READY/STANDBY, or cloud billing APIs).
type CostMeter interface {
	// Advance notifies the meter of node states before a lifecycle transition.
	Advance(now time.Time, samples []NodeCostSample)
	// IntervalCost returns the monetary cost accrued in the current control interval,
	// resetting the interval accumulator/baseline when reset is true.
	IntervalCost(ctx context.Context, now time.Time, samples []NodeCostSample, reset bool) (float64, error)
}

// HourlyCostMeter integrates a flat per-node hourly tariff across all allocated nodes in the ring.
type HourlyCostMeter struct {
	CostPerNodeHour float64

	mu           sync.Mutex
	lastAt       time.Time
	intervalCost float64
}

// NewHourlyCostMeter constructs an HourlyCostMeter with the given hourly tariff per node.
func NewHourlyCostMeter(costPerNodeHour float64) *HourlyCostMeter {
	if costPerNodeHour < 0 {
		costPerNodeHour = 0
	}
	return &HourlyCostMeter{
		CostPerNodeHour: costPerNodeHour,
		lastAt:          time.Now(),
	}
}

// NodeCostPerHour returns the hourly monetary cost of a single allocated node sample.
func (m *HourlyCostMeter) NodeCostPerHour(_ NodeCostSample) float64 {
	return m.CostPerNodeHour
}

func (m *HourlyCostMeter) advanceLocked(now time.Time, samples []NodeCostSample) {
	if m.lastAt.IsZero() || !now.After(m.lastAt) {
		m.lastAt = now
		return
	}
	dtHours := now.Sub(m.lastAt).Seconds() / 3600.0
	var totalHourly float64
	for _, s := range samples {
		totalHourly += m.NodeCostPerHour(s)
	}
	m.intervalCost += totalHourly * dtHours
	m.lastAt = now
}

// Advance integrates the hourly tariff from the previous timestamp up to now.
func (m *HourlyCostMeter) Advance(now time.Time, samples []NodeCostSample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, samples)
}

// IntervalCost advances the integrator up to now, returns the accrued monetary cost,
// and resets the interval accumulator when reset is true.
func (m *HourlyCostMeter) IntervalCost(_ context.Context, now time.Time, samples []NodeCostSample, reset bool) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, samples)
	cost := m.intervalCost
	if reset {
		m.intervalCost = 0
	}
	return cost, nil
}
