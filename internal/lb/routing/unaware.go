package routing

import (
	"strings"
	"sync"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/discovery"
	"github.com/serverledge-faas/serverledge/internal/lb/proxy"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

type ArchitectureUnawareBalancer struct {
	mu sync.Mutex

	// instead of classic lists we will use hashRings (see topology/ring.go) to implement a consistent hashing technique
	hashRing *topology.HashRing

	// round-robin: used for non-invocation requests
	rrIndex int
}

// NewArchitectureUnawareBalancer Constructor
func NewArchitectureUnawareBalancer(targets []*middleware.ProxyTarget) *ArchitectureUnawareBalancer {

	// REPLICAS is the number of times each physical node will appear in the hash ring. This is done to improve how
	// virtual nodes (i.e.: replicas of each physical node) are distributed over the ring, to reduce variation.
	REPLICAS := config.GetInt(config.REPLICAS, 128)
	logging.L().Info("initialized architecture-unaware balancer", "replicas", REPLICAS)

	b := &ArchitectureUnawareBalancer{
		hashRing: topology.NewHashRing(REPLICAS),
	}

	// to stay consistent with the old RoundRobinLoadBalancer, we'll still a single target list, that will contain all nodes,
	// both ARM and x86. We will now sort them into the respective hashRings.
	for _, t := range targets {
		arch := t.Meta["arch"]
		if arch == container.ARM || arch == container.X86 {
			b.AddTarget(t)
		} else {
			logging.L().Warn("unknown architecture for node; skipping", "node", t.Name, "arch", arch)
		}
	}

	return b
}

// Next Used by Echo Proxy middleware to select the next target dynamically
func (b *ArchitectureUnawareBalancer) Next(c echo.Context) *middleware.ProxyTarget {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !isInvoke(c) {
		lbstats.Counters.NonInvokeRequests.Add(1)
		// fallback to round-robin
		if b.hashRing.Size() == 0 {
			proxy.SetNoTargets(c)
			return nil
		}
		b.rrIndex = (b.rrIndex + 1) % b.hashRing.Size()
		candidate := b.hashRing.GetAllTargets()[b.rrIndex]
		logging.L().Debug("forwarding non-invoke request", "path", c.Path(), "target", candidate.Name)
		return candidate
	}

	lbstats.Counters.InvokeRequests.Add(1)
	funcName := extractFunctionName(c)        // get function's name from request's URL
	fun, ok := function.GetFunction(funcName) // we use this to leverage cache before asking etcd
	if !ok {
		lbstats.Counters.Rejections.Add(1)
		logging.L().Warn("dropping request for unknown function", "function", funcName)
		return nil
	}

	reqID := shortuuid.New()
	c.Request().Header.Set("Serverledge-MAB-Request-ID", reqID)

	candidate := b.hashRing.Get(fun)

	if candidate != nil {
		// Remove the memory that this function will use (this will then be updated again once the function is executed)
		topology.NodeMetrics.Reserve(candidate.Name, fun.MemoryMB, fun.CPUDemand, -fun.CPUDemand)
		if tag := topology.GetTargetMachineTag(candidate); tag != "" {
			c.Set(proxy.TelemetryHandleKey, lbstats.RingTelemetry.StartRequest(tag))
		}
	}
	return candidate
}

func isInvoke(c echo.Context) bool {
	return strings.HasPrefix(c.Path(), "/invoke/")
}

// AddTarget Echo requires this method for dynamic load-balancing. It simply inserts a new node in the respective ring.
func (b *ArchitectureUnawareBalancer) AddTarget(t *middleware.ProxyTarget) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	nodeInfo := discovery.GetSingleTargetInfo(t)
	// Every time we add a node, we set the information about its available memory
	if nodeInfo != nil {
		totalMemoryMb := nodeInfo.TotalMemory
		availableMemoryMb := nodeInfo.AvailableMemory
		freeCpu := nodeInfo.TotalCPU - nodeInfo.UsedCPU
		// Update will update the freeMemory only if the information in nodeInfo is fresher than what we
		// already have in the topology.NodeMetrics cache.
		topology.NodeMetrics.Update(t.Name, availableMemoryMb, totalMemoryMb, nodeInfo.LastUpdateTime, freeCpu)
	}

	b.hashRing.Add(t)

	return true
}

// RemoveTarget Echo requires this method to remove a target by name
func (b *ArchitectureUnawareBalancer) RemoveTarget(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	topology.NodeMetrics.Remove(name)

	if b.hashRing.RemoveByName(name) {
		return true
	}
	return false
}
