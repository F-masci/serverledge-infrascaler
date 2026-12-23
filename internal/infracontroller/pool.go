package infracontroller

import (
	"fmt"
	"time"
)

// countsLocked returns the current capacity in equivalent weight units of
// ready, provisioning, draining, and standby nodes.
func (c *Controller) countsLocked() (ready, provisioning, draining, standby int) {
	for _, n := range c.nodes {
		w := n.Flavor.Weight
		switch n.State {
		case NodeStateReady:
			ready += w
		case NodeStateProvisioning:
			provisioning += w
		case NodeStateDraining:
			draining += w
		case NodeStateStandby:
			standby += w
		}
	}
	return ready, provisioning, draining, standby
}

// weightedUtilizationLocked computes capacity-weighted CPU and memory utilization across READY nodes.
func (c *Controller) weightedUtilizationLocked() (float64, float64) {
	var totalCPU, usedCPU float64
	var totalMem, usedMem int64

	for _, n := range c.nodes {
		if n.State != NodeStateReady {
			continue
		}
		totalCPU += n.TotalCPUs
		usedCPU += n.LastUsedCPU
		totalMem += n.TotalMemMB
		usedMem += n.LastUsedMemMB
	}

	avgCPU := 0.0
	if totalCPU > 0 {
		avgCPU = clamp01(usedCPU / totalCPU)
	}
	avgMem := 0.0
	if totalMem > 0 {
		avgMem = clamp01(float64(usedMem) / float64(totalMem))
	}
	return avgCPU, avgMem
}

// remainingQuotaLocked returns the number of nodes that can still be provisioned.
func (c *Controller) remainingQuotaLocked() int {
	ready, provisioning, draining, standby := c.countsLocked()
	allocated := ready + provisioning + draining + standby
	if allocated >= c.cfg.MaxNodes {
		return 0
	}
	return c.cfg.MaxNodes - allocated
}

// cooldownReadyLocked reports whether enough time has elapsed since the last transition.
func (c *Controller) cooldownReadyLocked(now time.Time) bool {
	if c.cfg.Cooldown <= 0 || c.lastTransitionAt.IsZero() {
		return true
	}
	return now.Sub(c.lastTransitionAt) >= c.cfg.Cooldown
}

// nextNodeNameLocked generates a deterministic, unique worker name within the ring.
func (c *Controller) nextNodeNameLocked() string {
	for {
		c.nextNodeSeq++
		candidate := fmt.Sprintf("%s-%s-%d", c.cfg.Area, c.cfg.RingID, c.nextNodeSeq)
		if _, exists := c.nodes[candidate]; !exists {
			return candidate
		}
	}
}

// clamp01 restricts a utilization ratio to the closed interval [0.0, 1.0].
func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
