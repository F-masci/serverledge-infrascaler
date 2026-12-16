package power

import (
	"context"
	"sync"
	"time"
)

// LinearMeter is a per-node model-based Meter implementing the linear utilization model:
//   - READY:        IdleWatts + (BusyWatts - IdleWatts) * clamp(CPUUtil, 0, 1)
//   - PROVISIONING: BootWatts
//   - DRAINING:     DrainWatts
//
// It integrates instantaneous power in continuous time across Advance/IntervalEnergyKWh calls.
type LinearMeter struct {
	Profile Profile

	mu                sync.Mutex
	lastSampleAt      time.Time
	intervalEnergyKWh float64
}

// NewLinearMeter builds a per-node LinearMeter with the given power profile.
func NewLinearMeter(profile Profile) *LinearMeter {
	return &LinearMeter{Profile: profile}
}

// LinearFactory returns a Factory creating independent LinearMeter instances with profile.
func LinearFactory(profile Profile) Factory {
	return func() Meter {
		return NewLinearMeter(profile)
	}
}

// NodePowerWatts computes the instantaneous power draw (W) for the node sample.
func (m *LinearMeter) NodePowerWatts(sample NodeSample) float64 {
	switch sample.State {
	case NodeStateReady:
		u := clamp01(sample.CPUUtil)
		return m.Profile.IdleWatts + (m.Profile.BusyWatts-m.Profile.IdleWatts)*u
	case NodeStateProvisioning:
		return m.Profile.BootWatts
	case NodeStateDraining:
		return m.Profile.DrainWatts
	case NodeStateStandby:
		return m.Profile.StandbyWatts
	default:
		return 0
	}
}

// Advance integrates the linear power model for this node over [lastSampleAt, now].
func (m *LinearMeter) Advance(now time.Time, sample NodeSample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, sample)
}

// IntervalEnergyKWh advances the integral up to now and returns the accumulated kWh for this node.
func (m *LinearMeter) IntervalEnergyKWh(_ context.Context, now time.Time, sample NodeSample, reset bool) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.advanceLocked(now, sample)
	energy := m.intervalEnergyKWh
	if reset {
		m.intervalEnergyKWh = 0
	}
	return energy, nil
}

func (m *LinearMeter) advanceLocked(now time.Time, sample NodeSample) {
	if m.lastSampleAt.IsZero() {
		m.lastSampleAt = now
		return
	}
	dt := now.Sub(m.lastSampleAt).Seconds()
	if dt <= 0 {
		return
	}
	watts := m.NodePowerWatts(sample)
	m.intervalEnergyKWh += (watts * dt) / 3_600_000.0
	m.lastSampleAt = now
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
