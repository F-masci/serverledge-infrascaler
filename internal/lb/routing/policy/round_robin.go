package policy

import "slices"

// RoundRobinFrom performs Round Robin only over the supplied compatible tags.
// It preserves the deterministic global order stored in b.Order.
// Skip empty rings unless they can wake. Advance the shared cursor only after
// selecting a known ring. Routing owns worker selection and fallback.
func (b Selector) RoundRobinFrom(tags []string) string {
	if len(tags) == 0 {
		return ""
	}

	for i := 0; i < len(b.Order); i++ {
		index := (*b.Cursor + i) % len(b.Order)
		tag := b.Order[index]

		if !slices.Contains(tags, tag) {
			continue
		}

		ring := b.Rings[tag]
		isEmptyRing := ring == nil || ring.Size() == 0
		if isEmptyRing && !b.Wake.IsWakeable(tag) {
			continue
		}

		*b.Cursor = (index + 1) % len(b.Order)
		return tag
	}

	// Fallback for wakeable tags not yet seen in b.Order (0 initial nodes).
	return tags[0]
}

// RoundRobin selects the architecture/tag using a Round Robin policy.
//
// This is used for non-invoke requests, where there is no specific function and
// therefore no function-specific compatibility filter. It still checks that the
// selected ring has at least one node available.
func (b Selector) RoundRobin() string {
	if len(b.Order) == 0 {
		return ""
	}

	for i := 0; i < len(b.Order); i++ {
		index := (*b.Cursor + i) % len(b.Order)
		tag := b.Order[index]

		ring := b.Rings[tag]
		if ring == nil || ring.Size() == 0 {
			continue
		}

		*b.Cursor = (index + 1) % len(b.Order)
		return tag
	}

	return ""
}
