package routing

import (
	"slices"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

// getCandidateFromTag tries to select a concrete target from a specific ring/tag.
func (b *ArchitectureAwareBalancer) getCandidateFromTag(tag string, fun *function.Function) *middleware.ProxyTarget {
	if tag == "" {
		return nil
	}

	ring := b.rings[tag]
	if ring == nil || ring.Size() == 0 {
		return nil
	}

	return ring.Get(fun)
}

// getCandidateFromFallbackTags iterates through the other compatible rings in a
// deterministic order and returns the first candidate that can execute the function.
func (b *ArchitectureAwareBalancer) getCandidateFromFallbackTags(selectedTag string, compatibleTags []string, fun *function.Function) *middleware.ProxyTarget {
	for _, tag := range b.architectures {
		if tag == selectedTag {
			continue // already tried
		}

		if !slices.Contains(compatibleTags, tag) {
			continue
		}

		candidate := b.getCandidateFromTag(tag, fun)
		if candidate != nil {
			logging.L().Debug("using fallback ring", "fallback_ring", tag, "selected_ring", selectedTag)
			return candidate
		}
	}

	return nil
}
