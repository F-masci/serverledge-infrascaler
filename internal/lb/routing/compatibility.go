package routing

import (
	"slices"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

// compatibleTagsForFunction returns the machine tags that can currently execute fun.
//
// A tag is compatible if:
//  1. the corresponding ring exists and has at least one target;
//  2. the tag is mapped to a physical/runtime architecture;
//  3. the function supports that physical/runtime architecture;
//  4. the tag matches the configured tag pattern, if any.
//
// The tag pattern is read from the Function itself.
// If the function has no TagPattern, every machine_tag is accepted.
func (b *ArchitectureAwareBalancer) compatibleTagsForFunction(fun *function.Function) []string {
	compatibleTags := make([]string, 0)

	if fun == nil {
		return nil
	}
	pattern := fun.TagPattern

	for _, tag := range b.architectures {
		ring := b.rings[tag]
		if ring == nil || ring.Size() == 0 {
			continue
		}

		arch, ok := b.tagToArch[tag]
		if !ok || arch == "" {
			logging.L().Warn("missing physical architecture for tag", "tag", tag)
			continue
		}

		if !fun.SupportsArch(arch) {
			continue
		}

		if !mab.MachineTagMatchesRequirement(tag, pattern) {
			continue
		}
		compatibleTags = append(compatibleTags, tag)

		logging.L().Debug("compatible tag found",
			"function", fun.Name,
			"tag", tag,
			"arch", arch,
			"pattern", pattern,
			"ring_size", ring.Size(),
		)
	}

	// Policy-first scale-to-zero: include compatible wakeable rings even when scaled to 0 nodes.
	for _, wakeTag := range b.wakeHolder.CompatibleWakeRings(fun) {
		if !slices.Contains(compatibleTags, wakeTag) {
			compatibleTags = append(compatibleTags, wakeTag)
		}
	}

	logging.L().Debug("computed compatible tags", "function", fun.Name, "tags", strings.Join(compatibleTags, ","))
	return compatibleTags
}

// Only a unique compatible ring can own a refusal before assignment.
func recordUnrouted(tags []string) {
	if len(tags) == 1 {
		lbstats.RingTelemetry.RecordRejection(tags[0])
	} else if len(tags) > 1 {
		lbstats.RingTelemetry.RecordRejection("")
	}
}
