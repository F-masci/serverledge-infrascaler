package cost

import (
	"context"
	"time"
)

// NodeState represents the lifecycle state of a node for monetary cost accounting.
type NodeState string

const (
	NodeStateProvisioning NodeState = "provisioning"
	NodeStateReady        NodeState = "ready"
	NodeStateDraining     NodeState = "draining"
	NodeStateStandby      NodeState = "standby"
)

// NodeSample is a point-in-time observation of a single node passed to its Meter.
// Model-based meters use State (and RingID); cloud/billing meters (e.g. spot pricing,
// AWS/GCP billing APIs) can use NodeName, RingID, or ProviderID.
type NodeSample struct {
	NodeName   string
	RingID     string
	ProviderID string
	State      NodeState
}

// Profile holds the hourly monetary cost rates for a node or ring.
type Profile struct {
	CostPerNodeHour        float64
	StandbyCostPerNodeHour float64
}

// Meter owns infrastructural monetary cost accounting for a SINGLE node.
//
// Implementations can either:
//   - integrate a rate model over time via Advance + IntervalCost (e.g. HourlyMeter), or
//   - query an external billing/pricing source directly in IntervalCost and leave Advance as a no-op.
//
// Implementations must be safe for concurrent use.
type Meter interface {
	// Advance notifies the node's meter of a lifecycle transition at timestamp now.
	// External billing meters may implement this as a no-op.
	Advance(now time.Time, sample NodeSample)

	// IntervalCost returns the infrastructural monetary cost accrued by this node over
	// the current observation interval up to now. When reset is true, the interval
	// accumulator/baseline is reset for the next interval.
	IntervalCost(ctx context.Context, now time.Time, sample NodeSample, reset bool) (float64, error)
}

// Factory creates a new per-node Meter instance when a node is first observed.
type Factory func() Meter
