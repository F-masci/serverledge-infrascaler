package lb

import (
	"fmt"
	"sync"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/mab"
)

const MAB = "MAB"
const RR = "RoundRobin"

var AllMemoryAvailable = int64(10_000_000) // A high value to symbolize all memory is free

// MemoryChecker checks cached memory admission independently of CPU admission.
type MemoryChecker interface {
	HasEnoughMemory(target *middleware.ProxyTarget, fun *function.Function) bool
}

type DefaultMemoryChecker struct{}

func (m *DefaultMemoryChecker) HasEnoughMemory(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	metric, ok := NodeMetrics.GetMetric(candidate.Name)
	if !ok {
		return true
	}
	logging.L().Debug("checking candidate memory",
		"candidate", candidate.Name,
		"free_mb", metric.FreeMemoryMB,
		"function", fun.Name,
		"required_mb", fun.MemoryMB,
	)
	return metric.FreeMemoryMB >= fun.MemoryMB
}

// CPUChecker checks cached CPU admission independently of memory admission.
type CPUChecker interface {
	HasEnoughCPU(target *middleware.ProxyTarget, fun *function.Function) bool
}

type DefaultCPUChecker struct{}

func (c *DefaultCPUChecker) HasEnoughCPU(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	metric, ok := NodeMetrics.GetMetric(candidate.Name)
	if !ok {
		return true
	}
	logging.L().Debug("checking candidate CPU",
		"candidate", candidate.Name,
		"free_cpu", fmt.Sprintf("%.3f", metric.FreeCPU),
		"function", fun.Name,
		"required_cpu", fmt.Sprintf("%.3f", fun.CPUDemand),
	)
	return metric.FreeCPU >= fun.CPUDemand
}

var NodeMetrics = &NodeMetricCache{
	metrics: make(map[string]NodeMetric),
}

type NodeMetric struct {
	TotalMemoryMB int64
	FreeMemoryMB  int64
	LastUpdate    int64
	TotalCPU      float64
	FreeCPU       float64
}

type NodeMetricCache struct {
	mu      sync.RWMutex
	metrics map[string]NodeMetric
}

func (c *NodeMetricCache) GetMetric(nodeName string) (NodeMetric, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	metric, ok := c.metrics[nodeName]
	return metric, ok
}

// Update info about memory of a specific node. If totalMemMB = 0, then we keep the previous value.
func (c *NodeMetricCache) Update(nodeName string, freeMemMB int64, totalMemMB int64, updateTime int64, freeCpu float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	curr, ok := c.metrics[nodeName]
	if ok && (updateTime < curr.LastUpdate) {
		return // if this branch is taken, we do not update. The info we already have is "fresher" than the one we received now
	}

	if totalMemMB == 0 && ok {
		totalMemMB = curr.TotalMemoryMB
	}

	c.metrics[nodeName] = NodeMetric{
		TotalMemoryMB: totalMemMB,
		FreeMemoryMB:  freeMemMB,
		LastUpdate:    updateTime,
		FreeCPU:       freeCpu,
	}
}

func (c *NodeMetricCache) GetFreeMemory(nodeName string) int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	val, ok := c.metrics[nodeName]
	if !ok {
		// This can probably only happen in the first phases of execution of Serverledge; we have the list of neighbors
		// but we haven't completed yet the first polling round for status information. This means the full system has
		// already started and there should be enough free memory.
		// Plus, these are cloud nodes, so the total memory should be sufficient to execute any function.
		return AllMemoryAvailable
	}

	return val.FreeMemoryMB
}

// Calculate the avg utilization and normalized cost profile of each MAB arm.
//
// The arm is the machine_tag/ring, so these maps are keyed by tag, for example:
// "x86-tiny", "x86-large", "x86-tiny/gpu/nvidia", "arm-tiny".
func (b *GeneralLoadBalancer) calculateSystemContext() *mab.Context {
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
			metric, ok := NodeMetrics.GetMetric(node.Name)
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
