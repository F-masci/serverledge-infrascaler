package flavor

// StaticSelector preserves legacy deterministic behavior:
// always resumes the lexicographically first fitting STANDBY node, provisions the smallest
// flavor that fits RemainingQuota, and consolidates the least-loaded READY node.
type StaticSelector struct{}

// NewStaticSelector returns a StaticSelector instance.
func NewStaticSelector() *StaticSelector {
	return &StaticSelector{}
}

func (s *StaticSelector) Name() string {
	return SelectorStatic
}

// SelectStandbyResume selects the lexicographically first STANDBY node that fits within headroom.
func (s *StaticSelector) SelectStandbyResume(ctx ScaleOutContext, standby []NodeSnapshot) (string, bool) {
	headroom := ctx.MaxCapacity - (ctx.ReadyCapacity + ctx.ProvisioningCapacity)
	if headroom <= 0 {
		return "", false
	}

	// Select the lexicographically first standby node that fits within headroom.
	var best *NodeSnapshot
	for i := range standby {
		cand := &standby[i]
		if cand.Flavor.Weight > headroom {
			continue
		}

		if best == nil || cand.NodeName < best.NodeName {
			best = cand
		}

	}

	if best == nil {
		return "", false
	}

	return best.NodeName, true
}

// SelectScaleOutFlavor selects the smallest NodeFlavor that fits within RemainingQuota.
func (s *StaticSelector) SelectScaleOutFlavor(ctx ScaleOutContext) (NodeFlavor, bool) {
	for _, f := range ctx.Flavors {
		if f.Weight <= ctx.RemainingQuota {
			return f, true
		}
	}
	return NodeFlavor{}, false
}

// SelectScaleInCandidate selects the least-loaded READY node from eligible candidates.
func (s *StaticSelector) SelectScaleInCandidate(_ ScaleInContext, eligible []NodeSnapshot) (string, bool) {
	if len(eligible) == 0 {
		return "", false
	}
	sorted := append([]NodeSnapshot(nil), eligible...)
	sortByLeastLoaded(sorted)
	return sorted[0].NodeName, true
}
