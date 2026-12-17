package flavor

import (
	"fmt"
	"sort"
	"strings"
)

const (
	// SelectorStatic always selects the default/smallest fitting flavor (legacy homogeneous behavior).
	SelectorStatic = "static"
	// SelectorDeficit estimates capacity deficit via target utilization and selects the smallest covering flavor.
	SelectorDeficit = "deficit"

	defaultTargetUtil = 0.70
	defaultSafeUtil   = 0.80
)

// SelectorConfig holds tunable parameters for built-in Selector implementations.
type SelectorConfig struct {
	// TargetUtil is the target utilization used by DeficitSelector in scale-out (default 0.70).
	TargetUtil float64
	// SafeUtil is the maximum post-removal utilization preferred by DeficitSelector in scale-in (default 0.80).
	SafeUtil float64
}

// NodeSnapshot is a read-only snapshot of a managed node passed to Selector.
type NodeSnapshot struct {
	NodeName   string
	Flavor     NodeFlavor
	CPUUtil    float64
	MemUtil    float64
	InFlight   int64
	TotalCPUs  float64
	TotalMemMB int64
}

// ScaleOutContext provides the current ring state and telemetry needed to choose a flavor on scale-out.
type ScaleOutContext struct {
	Flavors              []NodeFlavor // Sorted ascending by Weight.
	ReadyCapacity        int
	ProvisioningCapacity int
	DrainingCapacity     int
	StandbyCapacity      int
	RemainingQuota       int
	MaxCapacity          int
	CPUUtilization       float64
	MemoryUtilization    float64
	RecentArrivals       int64
	BacklogCount         int64
	IntervalRejections   int64
	IsWakeOnDemand       bool
}

// ScaleInContext provides the current ring state needed to choose a READY node to consolidate on scale-in.
type ScaleInContext struct {
	ReadyCapacity     int
	MinCapacity       int
	CPUUtilization    float64
	MemoryUtilization float64
}

// Selector encapsulates the local Infra Controller policy for choosing:
//   - which STANDBY node (if any) to resume on scale-out,
//   - which NodeFlavor to cold-provision on scale-out, and
//   - which eligible READY node to drain on scale-in.
type Selector interface {
	Name() string
	SelectStandbyResume(ctx ScaleOutContext, standby []NodeSnapshot) (string, bool)
	SelectScaleOutFlavor(ctx ScaleOutContext) (NodeFlavor, bool)
	SelectScaleInCandidate(ctx ScaleInContext, eligible []NodeSnapshot) (string, bool)
}

// NewSelector constructs a built-in Selector by name.
func NewSelector(name string, cfg SelectorConfig) (Selector, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", SelectorStatic:
		return NewStaticSelector(), nil
	case SelectorDeficit:
		return NewDeficitSelector(cfg.TargetUtil, cfg.SafeUtil), nil
	default:
		return nil, fmt.Errorf("unsupported flavor selector %q (expected %q or %q)", name, SelectorStatic, SelectorDeficit)
	}
}

func sortByLeastLoaded(nodes []NodeSnapshot) {
	sort.Slice(nodes, func(i, j int) bool {
		return lessLoaded(nodes[i], nodes[j])
	})
}

func lessLoaded(a, b NodeSnapshot) bool {
	if a.InFlight != b.InFlight {
		return a.InFlight < b.InFlight
	}
	if a.CPUUtil != b.CPUUtil {
		return a.CPUUtil < b.CPUUtil
	}
	if a.MemUtil != b.MemUtil {
		return a.MemUtil < b.MemUtil
	}
	return a.NodeName < b.NodeName
}
