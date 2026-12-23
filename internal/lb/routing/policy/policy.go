package policy

import (
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
)

const MAB = "MAB"
const RR = "RoundRobin"

// Selector borrows the routing state for one selection while the balancer lock is held.
// Invoke and non-invoke traffic share the same cursor.
type Selector struct {
	Order  []string
	Cursor *int
	Rings  map[string]*topology.HashRing
	Wake   *wake.Holder
}

// Select selects the machine tag to prioritize for an invoke request.
//
// compatibleTags is the action mask supplied by the load balancer:
//
//   - without a function tag_pattern it contains every currently executable ring;
//   - with a tag_pattern it contains only the rings satisfying that constraint.
//
// In MAB mode the policy is always invoked, even when the mask contains one arm.
// This keeps constrained and unconstrained invocations on the same selection path.
func (b Selector) Select(funcName string, mode string, compatibleTags []string, ctx *mab.Context) string {
	if len(compatibleTags) == 0 {
		return ""
	}

	switch mode {
	case MAB:
		return b.selectMAB(funcName, compatibleTags, ctx)
	case RR:
		// Round Robin baseline: only compatible tags are considered.
		return b.RoundRobinFrom(compatibleTags)

	default:
		// Random baseline: only compatible tags are considered.
		return RandomFrom(compatibleTags)
	}
}
