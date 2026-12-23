package routing

import (
	"strings"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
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
	Rings() []RingInfo
	Mode() (string, bool)
}

type RingInfo struct {
	ID, Arch    string
	Nodes       int
	WakeEnabled bool
}

func (b *ArchitectureAwareBalancer) Rings() []RingInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	rings := make([]RingInfo, 0, len(b.rings))
	for tag, ring := range b.rings {
		size := 0
		if ring != nil {
			size = ring.Size()
		}
		rings = append(rings, RingInfo{ID: tag, Arch: b.tagToArch[tag], Nodes: size, WakeEnabled: b.wakeHolder.IsWakeable(tag)})
	}
	return rings
}

func (b *ArchitectureUnawareBalancer) Rings() []RingInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	size := 0
	if b.hashRing != nil {
		size = b.hashRing.Size()
	}
	return []RingInfo{{ID: "all", Nodes: size}}
}

// Mode reports the effective policy and whether any ring can be woken.
func (b *ArchitectureAwareBalancer) Mode() (string, bool) {
	return b.mode, b.wakeHolder.Enabled()
}

func (b *ArchitectureUnawareBalancer) Mode() (string, bool) {
	return "ConsistentHash", false
}
