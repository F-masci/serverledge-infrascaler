package cost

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
	retiredCost    float64
}

// NewTracker builds a per-ring Tracker with the given default Factory for its nodes.
// If defaultFactory is nil, it defaults to a zero-cost HourlyFactory.
func NewTracker(defaultFactory Factory) *Tracker {
	if defaultFactory == nil {
		defaultFactory = HourlyFactory(Profile{})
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

// RemoveNodeMeter removes the Meter entry for nodeName without draining residual cost.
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

// RetireNode drains the residual interval cost of a terminated node into the tracker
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
	if c, err := m.IntervalCost(ctx, now, sample, true); err == nil && c > 0 {
		t.mu.Lock()
		t.retiredCost += c
		t.mu.Unlock()
	}
}

// IntervalCost reads and aggregates the interval monetary cost across all node meters,
// including cost accrued by nodes retired earlier in the interval.
func (t *Tracker) IntervalCost(ctx context.Context, now time.Time, samples []NodeSample, reset bool) (float64, error) {
	var total float64
	for _, s := range samples {
		c, err := t.meterFor(s.NodeName).IntervalCost(ctx, now, s, reset)
		if err != nil {
			return 0, err
		}
		total += c
	}

	t.mu.Lock()
	total += t.retiredCost
	if reset {
		t.retiredCost = 0
	}
	t.mu.Unlock()

	return total, nil
}
