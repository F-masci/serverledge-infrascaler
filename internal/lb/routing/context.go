package routing

import (
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

// Calculate the avg utilization and normalized cost profile of each MAB arm.
//
// The arm is the machine_tag/ring, so these maps are keyed by tag, for example:
// "x86-tiny", "x86-large", "x86-tiny/gpu/nvidia", "arm-tiny".
func (b *ArchitectureAwareBalancer) calculateSystemContext() *mab.Context {
	usageMap := make(map[string]float64)

	for _, tag := range b.architectures {
		ring, ok := b.rings[tag]
		if !ok {
			usageMap[tag] = 1.0
			continue
		}

		var totalFree int64 = 0
		var totalCap int64 = 0

		nodes := ring.GetAllTargets()
		if len(nodes) == 0 {
			usageMap[tag] = 1.0 // If no node let's assume it's full. This arm will not be used anyway.
			continue
		}

		for _, node := range nodes {
			metric, ok := topology.NodeMetrics.GetMetric(node.Name)
			if ok && metric.TotalMemoryMB > 0 {
				totalFree += metric.FreeMemoryMB
				totalCap += metric.TotalMemoryMB
			} else {
				logging.L().Debug("node not yet in metrics cache; assuming full availability", "node", node.Name)
			}
		}

		if totalCap == 0 {
			usageMap[tag] = 0.0
		} else {
			used := float64(totalCap - totalFree)
			usageMap[tag] = used / float64(totalCap) // utilization in [0.0, 1.0]
		}
	}

	return &mab.Context{
		ArchMemUsage: usageMap,
	}
}
