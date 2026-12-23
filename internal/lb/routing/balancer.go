package routing

import (
	"sort"
	"strings"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

func New(targets []*middleware.ProxyTarget) (Balancer, bool) {
	// old Load Balancer: return middleware.NewRoundRobinBalancer(targets)
	isArchAware := config.GetBool(config.Arch_AWARENESS, false)

	if isArchAware {
		return NewArchitectureAwareBalancer(targets), true
	}
	return NewArchitectureUnawareBalancer(targets), false
}

// extractFunctionName retrieves the function's name by parsing the request's URL.
func extractFunctionName(c echo.Context) string {
	path := c.Request().URL.Path

	const prefix = "/invoke/"
	if !strings.HasPrefix(path, prefix) {
		return "" // not an invocation
	}

	return path[len(prefix):]
}

type Balancer interface {
	middleware.ProxyBalancer
	Live() LiveView
	Mode() (string, bool)
}

// Mode reports the effective policy and whether any ring can be woken.
func (b *ArchitectureAwareBalancer) Mode() (string, bool) {
	return b.mode, b.wakeHolder.Enabled()
}

func (b *ArchitectureUnawareBalancer) Mode() (string, bool) {
	return "ConsistentHash", false
}

type LiveView struct {
	lbstats.View
	Inventory []RingInfo
	Workers   int
}

type RingInfo struct {
	ID, Arch, State string
	Targets         []TargetInfo
	Wake            *wake.RingStatus
	FreeCPU         float64
	FreeMemoryMB    int64
	Measured        int
}

type TargetInfo struct {
	ID, Arch, Tag string
	Resources     topology.NodeMetric
}

func inventory(id, arch string, ring *topology.HashRing) RingInfo {
	info := RingInfo{ID: id, Arch: arch}
	if ring == nil {
		return info
	}
	info.Targets = make([]TargetInfo, 0, ring.Size())
	for _, t := range ring.GetAllTargets() {
		m, _ := topology.NodeMetrics.GetMetric(t.Name)
		info.Targets = append(info.Targets, TargetInfo{ID: t.Name, Arch: topology.GetTargetArch(t), Tag: topology.GetTargetMachineTag(t), Resources: m})
		if !m.LastFeedback.IsZero() {
			info.Measured++
			info.FreeCPU += m.FreeCPU
			info.FreeMemoryMB += m.FreeMemoryMB
		}
	}
	return info
}

// Copy membership under the routing lock. Sorting, duration summaries and
// rendering never block target selection.
func (b *ArchitectureAwareBalancer) Live() LiveView {
	b.mu.Lock()
	rings := make([]RingInfo, 0, len(b.rings))
	for tag, ring := range b.rings {
		rings = append(rings, inventory(tag, b.tagToArch[tag], ring))
	}
	v := LiveView{View: b.live.Snapshot(), Inventory: rings}
	b.mu.Unlock()
	waking := b.wakeHolder.Snapshot()
	for i := range v.Inventory {
		ring := &v.Inventory[i]
		if w, ok := waking[ring.ID]; ok {
			ring.Wake = &w
			delete(waking, ring.ID)
		}
	}
	// A scale-to-zero ring may have never registered a worker.
	for id, w := range waking {
		v.Inventory = append(v.Inventory, RingInfo{ID: id, Arch: w.Arch, Wake: &w})
	}
	v.prepare()
	return v
}

func (b *ArchitectureUnawareBalancer) Live() LiveView {
	b.mu.Lock()
	v := LiveView{View: b.live.Snapshot(), Inventory: []RingInfo{inventory("all", "", b.hashRing)}}
	b.mu.Unlock()
	v.prepare()
	return v
}

func (v *LiveView) prepare() {
	sort.Slice(v.Inventory, func(i, j int) bool { return v.Inventory[i].ID < v.Inventory[j].ID })
	for i := range v.Inventory {
		ring := &v.Inventory[i]
		sort.Slice(ring.Targets, func(i, j int) bool { return ring.Targets[i].ID < ring.Targets[j].ID })
		v.Workers += len(ring.Targets)
		switch {
		case len(ring.Targets) > 0:
			ring.State = "active"
		case ring.Wake != nil && ring.Wake.Waking:
			ring.State = "waking"
		case ring.Wake != nil:
			ring.State = "idle"
		default:
			ring.State = "empty"
		}
	}
}
