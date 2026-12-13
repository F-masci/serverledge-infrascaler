package power

import (
	"context"
	"time"
)

// NodeState represents the lifecycle state of a node for power accounting.
type NodeState string

const (
	NodeStateProvisioning NodeState = "provisioning"
	NodeStateReady        NodeState = "ready"
	NodeStateDraining     NodeState = "draining"
)

// NodeSample is a point-in-time observation of a single node passed to its Meter.
// Model-based meters use State and CPUUtil/MemUtil; hardware/telemetry meters
// (e.g. RAPL, IPMI, Kepler, Prometheus) can use NodeName, RingID, ProviderID, or APIURL.
type NodeSample struct {
	NodeName   string
	RingID     string
	ProviderID string
	APIURL     string
	State      NodeState
	CPUUtil    float64
	MemUtil    float64
}

// Profile holds the parameters of the linear power model for a node or ring.
type Profile struct {
	IdleWatts  float64
	BusyWatts  float64
	BootWatts  float64
	DrainWatts float64
}

// Meter owns electrical energy accounting for a SINGLE node.
//
// Implementations can either:
//   - integrate a power model over time via Advance + IntervalEnergyKWh (e.g. LinearMeter), or
//   - read hardware/agent counters directly in IntervalEnergyKWh (e.g. RAPL, Kepler, smart PDU)
//     and leave Advance as a no-op.
//
// Implementations must be safe for concurrent use.
type Meter interface {
	// Advance notifies the node's meter of a lifecycle or load transition at timestamp now.
	// Hardware counter meters may implement this as a no-op.
	Advance(now time.Time, sample NodeSample)

	// IntervalEnergyKWh returns the electrical energy (in kWh) consumed by this node over
	// the current observation interval up to now. When reset is true, the interval
	// accumulator/baseline is reset for the next interval.
	IntervalEnergyKWh(ctx context.Context, now time.Time, sample NodeSample, reset bool) (float64, error)
}

// Factory creates a new per-node Meter instance when a node is first observed.
type Factory func() Meter
