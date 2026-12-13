package power

import (
	"context"
	"sync"
	"time"
)

// Tracker manages one independent Meter instance per node within a ring.
//
// Resolution order for each node:
//  1. Explicit per-node override registered via SetNodeMeter(nodeName, meter)
//  2. Ring default factory (defaultFactory)
type Tracker struct {
	mu             sync.Mutex
	defaultFactory Factory
	nodes          map[string]Meter
	retiredEnergy  float64
}

// NewTracker builds a per-ring Tracker with the given default Factory for its nodes.
// If defaultFactory is nil, it defaults to a zero-watt LinearFactory.
func NewTracker(defaultFactory Factory) *Tracker {
	if defaultFactory == nil {
		defaultFactory = LinearFactory(Profile{})
	}
	return &Tracker{
		defaultFactory: defaultFactory,
		nodes:          make(map[string]Meter),
	}
}

// SetNodeMeter registers or replaces a dedicated Meter implementation for a specific node.
func (t *Tracker) SetNodeMeter(nodeName string, meter Meter) {
	if nodeName == "" || meter == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[nodeName] = meter
}

// RemoveNodeMeter removes the Meter entry for nodeName without draining residual energy.
func (t *Tracker) RemoveNodeMeter(nodeName string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.nodes, nodeName)
}

func (t *Tracker) meterFor(nodeName string) Meter {
	t.mu.Lock()
	defer t.mu.Unlock()
	if m, ok := t.nodes[nodeName]; ok {
		return m
	}
	m := t.defaultFactory()
	t.nodes[nodeName] = m
	return m
}

// Advance notifies each node's dedicated Meter of the current state at timestamp now.
func (t *Tracker) Advance(now time.Time, samples []NodeSample) {
	for _, s := range samples {
		t.meterFor(s.NodeName).Advance(now, s)
	}
}

// RetireNode drains the residual interval energy of a terminated node into the tracker
// and removes its Meter instance.
func (t *Tracker) RetireNode(ctx context.Context, now time.Time, sample NodeSample) {
	t.mu.Lock()
	m, ok := t.nodes[sample.NodeName]
	if ok {
		delete(t.nodes, sample.NodeName)
	}
	t.mu.Unlock()
	if !ok {
		return
	}
	if e, err := m.IntervalEnergyKWh(ctx, now, sample, true); err == nil && e > 0 {
		t.mu.Lock()
		t.retiredEnergy += e
		t.mu.Unlock()
	}
}

// IntervalEnergyKWh reads and aggregates the interval energy (kWh) across all node meters,
// including energy accrued by nodes retired earlier in the interval.
func (t *Tracker) IntervalEnergyKWh(ctx context.Context, now time.Time, samples []NodeSample, reset bool) (float64, error) {
	var total float64
	for _, s := range samples {
		e, err := t.meterFor(s.NodeName).IntervalEnergyKWh(ctx, now, s, reset)
		if err != nil {
			return 0, err
		}
		total += e
	}

	t.mu.Lock()
	total += t.retiredEnergy
	if reset {
		t.retiredEnergy = 0
	}
	t.mu.Unlock()

	return total, nil
}
