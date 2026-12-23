package topology

import (
	"sync"
	"time"
)

var AllMemoryAvailable = int64(10_000_000) // A high value to symbolize all memory is free
var NodeMetrics = &NodeMetricCache{
	metrics: make(map[string]NodeMetric),
}

type NodeMetric struct {
	TotalMemoryMB int64
	FreeMemoryMB  int64
	LastUpdate    int64
	LastFeedback  time.Time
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
		LastFeedback:  time.Now().UTC(),
		FreeCPU:       freeCpu,
	}
}

// Reserve applies the forwarding estimate under one lock so a concurrent worker
// report cannot be overwritten by a stale read-modify-write. On a cache miss,
// the caller supplies the remaining CPU estimate for its routing mode.
func (c *NodeMetricCache) Reserve(nodeName string, memoryMB int64, cpu, missingFreeCPU float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().Unix()
	metric, ok := c.metrics[nodeName]
	if ok && now < metric.LastUpdate {
		return
	}
	if !ok {
		// This can probably only happen in the first phases of execution of Serverledge; we have the list of neighbors
		// but we haven't completed yet the first polling round for status information. This means the full system has
		// already started and there should be enough free memory.
		// Plus, these are cloud nodes, so the total memory should be sufficient to execute any function.

		metric.FreeMemoryMB = AllMemoryAvailable
		metric.FreeCPU = missingFreeCPU
	} else {
		metric.FreeCPU -= cpu
	}
	metric.FreeMemoryMB -= memoryMB
	metric.LastUpdate = now
	c.metrics[nodeName] = metric
}

func (c *NodeMetricCache) Remove(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.metrics, name)
}
