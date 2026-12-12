package infracontroller

import (
	"context"
	"sync"
	"time"
)

// NodePowerSample captures the point-in-time state and resource utilization of a
// managed node needed by a PowerMeter to estimate or read its electrical energy usage.
type NodePowerSample struct {
	NodeName   string
	ProviderID string
	APIURL     string
	State      NodeState
	CPUUtil    float64
	MemUtil    float64
}

// PowerMeter abstracts the entire electrical energy accounting subsystem for a ring.
//
// Implementations can be:
//   - model-based (e.g., LinearPowerMeter or non-linear CPU/RAM curves), integrating
//     power piecewise across Advance() and IntervalEnergyKWh() calls;
//   - hardware/telemetry-based (e.g., Intel RAPL, Kepler/Prometheus, IPMI/PDU), where
//     Advance() is a no-op and IntervalEnergyKWh() pulls the delta of hardware Joule
//     counters directly with zero resolution loss.
type PowerMeter interface {
	// Advance notifies the meter of node states/utilizations before a state transition.
	Advance(now time.Time, samples []NodePowerSample)
	// IntervalEnergyKWh returns the electrical energy (in kWh) consumed in the current
	// control interval, resetting the interval accumulator/baseline when reset is true.
	IntervalEnergyKWh(ctx context.Context, now time.Time, samples []NodePowerSample, reset bool) (float64, error)
}

// PowerProfile defines the per-node parameters (in Watts) for LinearPowerMeter.
type PowerProfile struct {
	// IdleWatts is the steady-state power draw of a ready node at 0% CPU utilization.
	IdleWatts float64
	// BusyWatts is the power draw of a ready node at 100% CPU utilization.
	BusyWatts float64
	// BootWatts is the power draw while a node is provisioning/booting.
	BootWatts float64
	// DrainWatts is the power draw while a node is draining in-flight requests.
	DrainWatts float64
}

// LinearPowerMeter estimates ring energy by integrating a linear per-node power model
// (based on lifecycle state and CPU utilization) between Advance/Observe calls.
type LinearPowerMeter struct {
	Profile PowerProfile

	mu                sync.Mutex
	lastAt            time.Time
	intervalEnergyKWh float64
}

// NewLinearPowerMeter constructs a LinearPowerMeter from a PowerProfile, applying safe defaults.
func NewLinearPowerMeter(profile PowerProfile) *LinearPowerMeter {
	if profile.BusyWatts < profile.IdleWatts {
		profile.BusyWatts = profile.IdleWatts
	}
	if profile.BootWatts <= 0 {
		profile.BootWatts = profile.IdleWatts
	}
	if profile.DrainWatts <= 0 {
		profile.DrainWatts = profile.IdleWatts
	}
	return &LinearPowerMeter{
		Profile: profile,
		lastAt:  time.Now(),
	}
}

// NodePowerWatts computes the instantaneous power draw (in Watts) for a single node sample.
func (m *LinearPowerMeter) NodePowerWatts(sample NodePowerSample) float64 {
	switch sample.State {
	case NodeStateReady:
		util := clamp01(sample.CPUUtil)
		return m.Profile.IdleWatts + (m.Profile.BusyWatts-m.Profile.IdleWatts)*util
	case NodeStateProvisioning:
		return m.Profile.BootWatts
	case NodeStateDraining:
		return m.Profile.DrainWatts
	default:
		return 0.0
	}
}

func (m *LinearPowerMeter) advanceLocked(now time.Time, samples []NodePowerSample) {
	if m.lastAt.IsZero() || !now.After(m.lastAt) {
		m.lastAt = now
		return
	}
	dtSeconds := now.Sub(m.lastAt).Seconds()
	var totalWatts float64
	for _, s := range samples {
		totalWatts += m.NodePowerWatts(s)
	}
	// Convert Watt-seconds to kWh (1 kWh = 3,600,000 Watt-seconds).
	m.intervalEnergyKWh += (totalWatts * dtSeconds) / 3_600_000.0
	m.lastAt = now
}

// Advance integrates the linear power model from the previous timestamp up to now.
func (m *LinearPowerMeter) Advance(now time.Time, samples []NodePowerSample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, samples)
}

// IntervalEnergyKWh advances the integrator up to now, returns the accumulated kWh,
// and resets the interval accumulator when reset is true.
func (m *LinearPowerMeter) IntervalEnergyKWh(_ context.Context, now time.Time, samples []NodePowerSample, reset bool) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLocked(now, samples)
	energy := m.intervalEnergyKWh
	if reset {
		m.intervalEnergyKWh = 0
	}
	return energy, nil
}
