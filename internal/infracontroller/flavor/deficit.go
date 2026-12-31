package flavor

import (
	"math"
	"sort"
)

// DeficitSelector implements Target-Utilization Deficit Sizing on scale-out
// and Safe-Utilization Consolidation on scale-in.
//
// Separation of concerns: the zone controller decides only scaling direction
// and node count per ring, keeping the RL action space compact, while
// DeficitSelector maps each scale-out/scale-in step to a concrete instance
// flavor. Under linear per-vCPU cloud pricing and SPECpower scaling, pure cost-to-capacity
// greedy heuristics are indifferent across sizes (Qu et al., 2018); deficit
// sizing instead targets peak reactivity under long boot times and fine-grained
// fitting at low/moderate load.
//
// References:
//   - Proportional target-utilization sizing, ceil(C * (u / TargetUtil - 1)),
//     matching Kubernetes HPA / proportional elasticity controllers surveyed in:
//     T. Lorido-Botran, J. Miguel-Alonso, J. A. Lozano, "A Review of Auto-Scaling
//     Techniques for Elastic Applications in Cloud Environments", J. Grid Comput.
//     12(4), 2014; and C. Qu, R. N. Calheiros, R. Buyya, "Auto-Scaling Web
//     Applications in Clouds: A Taxonomy and Survey", ACM Comput. Surv. 51(4), 2018.
//   - Safe scale-in protection (u_after <= SafeUtil) to prevent post-removal
//     overload and flapping, akin to safe capacity release in:
//     A. Gandhi, M. Harchol-Balter, R. Raghunathan, M. A. Kozuch, "AutoScale:
//     Dynamic, Robust Capacity Management for Multi-Tier Data Centers",
//     ACM TOCS 30(4), 2012.
//   - Alternative heterogeneous VM selection approaches (cost-to-capacity / QoS
//     plans): U. Sharma et al., "Kingfisher", IEEE ICDCS 2011; H. Fernandez,
//     G. Pierre, T. Kielmann, IEEE IC2E 2014.
//
// Project-specific extensions: the pressure amplification factor
// (1 + (BacklogCount + IntervalRejections) / max(1, RecentArrivals)) applied
// to bottleneck utilization u = max(CPU, Mem) and the deterministic
// least-loaded tie-breaker in scale-in are local design choices.
type DeficitSelector struct {
	TargetUtil float64
	SafeUtil   float64
}

// NewDeficitSelector returns a DeficitSelector with validated utilization thresholds.
func NewDeficitSelector(targetUtil, safeUtil float64) *DeficitSelector {
	if targetUtil <= 0 || targetUtil >= 1 {
		targetUtil = defaultTargetUtil
	}
	if safeUtil <= 0 || safeUtil > 1 {
		safeUtil = defaultSafeUtil
	}
	return &DeficitSelector{
		TargetUtil: targetUtil,
		SafeUtil:   safeUtil,
	}
}

func (d *DeficitSelector) Name() string {
	return SelectorDeficit
}

// estimateDeficitUnits estimates the equivalent capacity units needed to bring effective
// bottleneck utilization back down to TargetUtil.
func (d *DeficitSelector) estimateDeficitUnits(ctx ScaleOutContext) int {
	if ctx.IsWakeOnDemand || ctx.ReadyCapacity <= 0 {
		return 1
	}
	u := math.Max(ctx.CPUUtilization, ctx.MemoryUtilization)
	if u <= 0 {
		return 1
	}

	pressure := float64(ctx.BacklogCount + ctx.IntervalRejections)
	denom := math.Max(1.0, float64(ctx.RecentArrivals))
	uEff := u * (1.0 + pressure/denom)

	deficit := float64(ctx.ReadyCapacity) * math.Max(0.0, uEff/d.TargetUtil-1.0)
	deficit -= float64(ctx.ProvisioningCapacity)
	if deficit <= 1.0 {
		return 1
	}
	return int(math.Ceil(deficit))
}

func (d *DeficitSelector) SelectStandbyResume(ctx ScaleOutContext, standby []NodeSnapshot) (string, bool) {
	headroom := ctx.MaxCapacity - (ctx.ReadyCapacity + ctx.ProvisioningCapacity)
	if headroom <= 0 || len(standby) == 0 {
		return "", false
	}

	fitting := make([]NodeSnapshot, 0, len(standby))
	for _, s := range standby {
		if s.Flavor.Weight <= headroom {
			fitting = append(fitting, s)
		}
	}
	if len(fitting) == 0 {
		return "", false
	}

	deficit := d.estimateDeficitUnits(ctx)
	sort.Slice(fitting, func(i, j int) bool {
		wi, wj := fitting[i].Flavor.Weight, fitting[j].Flavor.Weight
		if wi != wj {
			return wi < wj
		}
		return fitting[i].NodeName < fitting[j].NodeName
	})
	for _, s := range fitting {
		if s.Flavor.Weight >= deficit {
			return s.NodeName, true
		}
	}
	return fitting[len(fitting)-1].NodeName, true
}

func (d *DeficitSelector) SelectScaleOutFlavor(ctx ScaleOutContext) (NodeFlavor, bool) {
	fitting := make([]NodeFlavor, 0, len(ctx.Flavors))
	for _, f := range ctx.Flavors {
		if f.Weight <= ctx.RemainingQuota {
			fitting = append(fitting, f)
		}
	}
	if len(fitting) == 0 {
		return NodeFlavor{}, false
	}

	deficit := d.estimateDeficitUnits(ctx)
	for _, f := range fitting {
		if f.Weight >= deficit {
			return f, true
		}
	}
	return fitting[len(fitting)-1], true
}

func (d *DeficitSelector) SelectScaleInCandidate(ctx ScaleInContext, eligible []NodeSnapshot) (string, bool) {
	if len(eligible) == 0 {
		return "", false
	}

	u := math.Max(ctx.CPUUtilization, ctx.MemoryUtilization)
	safe := make([]NodeSnapshot, 0, len(eligible))
	for _, cand := range eligible {
		remCap := ctx.ReadyCapacity - cand.Flavor.Weight
		if remCap <= 0 {
			if u == 0 {
				safe = append(safe, cand)
			}
			continue
		}
		uAfter := (u * float64(ctx.ReadyCapacity)) / float64(remCap)
		if uAfter <= d.SafeUtil {
			safe = append(safe, cand)
		}
	}

	if len(safe) > 0 {
		sortByLeastLoaded(safe)
		return safe[0].NodeName, true
	}

	fallback := append([]NodeSnapshot(nil), eligible...)
	sort.Slice(fallback, func(i, j int) bool {
		wi, wj := fallback[i].Flavor.Weight, fallback[j].Flavor.Weight
		if wi != wj {
			return wi < wj
		}
		return lessLoaded(fallback[i], fallback[j])
	})
	return fallback[0].NodeName, true
}
