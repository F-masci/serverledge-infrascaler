package infracontroller

import (
	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
)

// matchFlavor resolves a configured NodeFlavor by exact flavor name first (if provided),
// falling back to matching by weight, and finally to the default flavor with weight overridden.
func (c *Controller) matchFlavor(flavorName string, weight int) flavor.NodeFlavor {
	if flavorName != "" {
		for _, f := range c.cfg.Flavors {
			if f.Name == flavorName {
				return f
			}
		}
	}

	for _, f := range c.cfg.Flavors {
		if f.Weight == weight {
			return f
		}
	}

	base := c.cfg.Flavors[0]
	base.Weight = weight
	if flavorName != "" {
		base.Name = flavorName
	}

	return base
}

// registerFlavorMetersLocked installs flavor-specific power/cost meters for nodeName when configured.
func (c *Controller) registerFlavorMetersLocked(nodeName string, f flavor.NodeFlavor) {
	if f.PowerProfile != nil {
		c.powerTracker.SetNodeMeter(nodeName, power.NewLinearMeter(*f.PowerProfile))
	}
	if f.CostProfile != nil {
		c.costTracker.SetNodeMeter(nodeName, cost.NewHourlyMeter(*f.CostProfile))
	}
}

// toSnapshot converts a managedNode into a read-only flavor.NodeSnapshot for flavor.Selector.
func (n *managedNode) toSnapshot() flavor.NodeSnapshot {
	return flavor.NodeSnapshot{
		NodeName:   n.Ref.NodeName,
		Flavor:     n.Flavor,
		CPUUtil:    n.LastCPUUtil,
		MemUtil:    n.LastMemUtil,
		InFlight:   n.LastInFlight,
		TotalCPUs:  n.TotalCPUs,
		TotalMemMB: n.TotalMemMB,
	}
}

// buildScaleOutContextLocked constructs the flavor.ScaleOutContext snapshot under c.mu.
func (c *Controller) buildScaleOutContextLocked(isWake bool) flavor.ScaleOutContext {
	ready, prov, drain, standby := c.countsLocked()
	avgCPU, avgMem := c.weightedUtilizationLocked()
	return flavor.ScaleOutContext{
		Flavors:              c.cfg.Flavors,
		ReadyCapacity:        ready,
		ProvisioningCapacity: prov,
		DrainingCapacity:     drain,
		StandbyCapacity:      standby,
		RemainingQuota:       c.remainingQuotaLocked(),
		MaxCapacity:          c.cfg.MaxNodes,
		CPUUtilization:       avgCPU,
		MemoryUtilization:    avgMem,
		RecentArrivals:       c.lastTelemetry.RecentArrivals,
		BacklogCount:         c.lastTelemetry.BacklogCount,
		IntervalRejections:   c.lastTelemetry.IntervalRejections,
		IsWakeOnDemand:       isWake,
	}
}

// buildScaleInContextLocked constructs the flavor.ScaleInContext snapshot under c.mu.
func (c *Controller) buildScaleInContextLocked() flavor.ScaleInContext {
	ready, _, _, _ := c.countsLocked()
	avgCPU, avgMem := c.weightedUtilizationLocked()
	return flavor.ScaleInContext{
		ReadyCapacity:     ready,
		MinCapacity:       c.cfg.MinNodes,
		CPUUtilization:    avgCPU,
		MemoryUtilization: avgMem,
	}
}

// standbySnapshotsLocked returns snapshots of all nodes currently in STANDBY.
func (c *Controller) standbySnapshotsLocked() []flavor.NodeSnapshot {
	if c.standbyProvider == nil {
		return nil
	}
	out := make([]flavor.NodeSnapshot, 0)
	for _, n := range c.nodes {
		if n.State == NodeStateStandby {
			out = append(out, n.toSnapshot())
		}
	}
	return out
}

// eligibleScaleInSnapshotsLocked returns all READY nodes whose removal keeps ready capacity >= MinNodes.
func (c *Controller) eligibleScaleInSnapshotsLocked() []flavor.NodeSnapshot {
	readyCap, _, _, _ := c.countsLocked()
	eligible := make([]flavor.NodeSnapshot, 0, len(c.nodes))
	for _, n := range c.nodes {
		futureReadyCap := readyCap - n.Flavor.Weight
		if n.State == NodeStateReady && futureReadyCap >= c.cfg.MinNodes {
			eligible = append(eligible, n.toSnapshot())
		}
	}
	return eligible
}

// selectScaleInCandidateLocked delegates READY node selection to the configured FlavorSelector.
func (c *Controller) selectScaleInCandidateLocked() *managedNode {
	eligible := c.eligibleScaleInSnapshotsLocked()
	if len(eligible) == 0 {
		return nil
	}

	name, ok := c.flavorSelector.SelectScaleInCandidate(c.buildScaleInContextLocked(), eligible)
	if !ok {
		return nil
	}
	return c.nodes[name]
}
