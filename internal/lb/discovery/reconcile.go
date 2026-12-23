package discovery

import (
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

// reconcileTargets reconciles discovered endpoints against currentTargets.
// When pollRetained is true, retained targets whose metadata did not change have
// their /status refreshed once; watch-driven updates pass pollRetained=false so
// membership changes take effect immediately without redundant status polling.
func reconcileTargets(balancer middleware.ProxyBalancer, currentTargets, targets []*middleware.ProxyTarget, pollRetained bool) {
	toKeep := make([]bool, len(currentTargets))
	refreshed := make([]bool, len(currentTargets))
	for i := range currentTargets {
		toKeep[i] = false
	}
	for _, t := range targets {
		toAdd := true
		for i, curr := range currentTargets {
			if curr.Name == t.Name {
				// A name can be reused with a different endpoint, weight, or routing metadata.
				hasSameURL := curr.URL.String() == t.URL.String()
				hasSameArch := topology.GetTargetArch(curr) == topology.GetTargetArch(t)
				hasSameMachineTag := topology.GetTargetMachineTag(curr) == topology.GetTargetMachineTag(t)
				hasSameWeight := topology.GetTargetWeight(curr) == topology.GetTargetWeight(t)

				if !hasSameURL || !hasSameArch || !hasSameMachineTag || !hasSameWeight {
					balancer.RemoveTarget(curr.Name)
					balancer.AddTarget(t)
					refreshed[i] = true // AddTarget already fetches the new target status.
				}

				toKeep[i] = true
				toAdd = false
				break
			}
		}
		if toAdd {
			logging.L().Info("target added", "node", t.Name, "tag", topology.GetTargetMachineTag(t), "url", t.URL.String())
			lbstats.Counters.TargetsAdded.Add(1)
			balancer.AddTarget(t)
		}
	}

	toRemove := make([]string, 0)
	for i, curr := range currentTargets {
		if !toKeep[i] {
			logging.L().Info("target removed", "node", curr.Name, "tag", topology.GetTargetMachineTag(curr))
			lbstats.Counters.TargetsRemoved.Add(1)
			toRemove = append(toRemove, curr.Name)
		} else if pollRetained && !refreshed[i] {
			// If we keep this node, then we'll update its info about free memory
			nodeInfo := GetSingleTargetInfo(curr)
			if nodeInfo != nil {
				totalMemory := nodeInfo.TotalMemory
				availableMemoryMb := nodeInfo.AvailableMemory
				freeCpu := nodeInfo.TotalCPU - nodeInfo.UsedCPU
				topology.NodeMetrics.Update(curr.Name, availableMemoryMb, totalMemory, nodeInfo.LastUpdateTime, freeCpu)
			}
		}
	}
	for _, curr := range toRemove {
		balancer.RemoveTarget(curr)
	}
}
