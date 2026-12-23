package infracontroller

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
)

// nodeSamplesLocked builds power and cost samples for a single managed node.
func (c *Controller) nodeSamplesLocked(nodeName string) (power.NodeSample, cost.NodeSample, bool) {
	n, ok := c.nodes[nodeName]
	if !ok {
		return power.NodeSample{}, cost.NodeSample{}, false
	}
	return power.NodeSample{
		NodeName:   n.Ref.NodeName,
		RingID:     c.cfg.RingID,
		ProviderID: n.Ref.ProviderID,
		APIURL:     n.Ref.APIURL,
		State:      power.NodeState(n.State),
		CPUUtil:    n.LastCPUUtil,
		MemUtil:    n.LastMemUtil,
	}, cost.NodeSample{
		NodeName:   n.Ref.NodeName,
		RingID:     c.cfg.RingID,
		ProviderID: n.Ref.ProviderID,
		State:      cost.NodeState(n.State),
	}, true
}

// snapshotPowerSamplesLocked builds a slice of power.NodeSample for all currently managed nodes.
func (c *Controller) snapshotPowerSamplesLocked() []power.NodeSample {
	samples := make([]power.NodeSample, 0, len(c.nodes))
	for _, n := range c.nodes {
		samples = append(samples, power.NodeSample{
			NodeName:   n.Ref.NodeName,
			RingID:     c.cfg.RingID,
			ProviderID: n.Ref.ProviderID,
			APIURL:     n.Ref.APIURL,
			State:      power.NodeState(n.State),
			CPUUtil:    n.LastCPUUtil,
			MemUtil:    n.LastMemUtil,
		})
	}
	return samples
}

// snapshotCostSamplesLocked builds a slice of cost.NodeSample for all currently managed nodes.
func (c *Controller) snapshotCostSamplesLocked() []cost.NodeSample {
	samples := make([]cost.NodeSample, 0, len(c.nodes))
	for _, n := range c.nodes {
		samples = append(samples, cost.NodeSample{
			NodeName:   n.Ref.NodeName,
			RingID:     c.cfg.RingID,
			ProviderID: n.Ref.ProviderID,
			State:      cost.NodeState(n.State),
		})
	}
	return samples
}

// advanceMetersLocked notifies the per-node PowerTracker and CostTracker up to now.
func (c *Controller) advanceMetersLocked(now time.Time) {
	c.powerTracker.Advance(now, c.snapshotPowerSamplesLocked())
	c.costTracker.Advance(now, c.snapshotCostSamplesLocked())
}
