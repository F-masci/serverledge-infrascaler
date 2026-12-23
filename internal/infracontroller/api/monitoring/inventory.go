package monitoring

import (
	"sort"

	ic "github.com/serverledge-faas/serverledge/internal/infracontroller"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

func counts(m map[ic.NodeState]int) map[string]int {
	return map[string]int{
		"ready":        m[ic.NodeStateReady],
		"provisioning": m[ic.NodeStateProvisioning],
		"draining":     m[ic.NodeStateDraining],
		"standby":      m[ic.NodeStateStandby],
	}
}

func resources(p ic.PoolStats) map[string]any {
	out := map[string]any{
		"total_cpu":       p.CPUs,
		"total_memory_mb": p.Memory,
		"sampled_nodes":   p.Measured,
	}
	if p.Measured > 0 {
		out["used_cpu"] = p.UsedCPU
		out["available_cpu"] = p.MeasuredCPU - p.UsedCPU
		out["used_memory_mb"] = p.UsedMemory
		out["available_memory_mb"] = p.MeasuredMemory - p.UsedMemory
		out["in_flight"] = p.InFlight
		if p.MeasuredCPU > 0 {
			out["cpu_utilization"] = p.UsedCPU / p.MeasuredCPU
		}
		if p.MeasuredMemory > 0 {
			out["memory_utilization"] = float64(p.UsedMemory) / float64(p.MeasuredMemory)
		}
	}
	return out
}

func nodes(s ic.ControllerStats) []map[string]any {
	rows := make([]map[string]any, 0, len(s.Nodes))
	for _, n := range s.Nodes {
		row := map[string]any{
			"node_id":             n.ID,
			"state":               n.State,
			"state_since":         shared.Timestamp(n.Since),
			"flavor":              n.Flavor,
			"weight":              n.Weight,
			"total_cpu":           n.CPUs,
			"total_memory_mb":     n.Memory,
			"last_sample_at":      shared.Timestamp(n.LastSample),
			"poll_failures_total": n.PollFailures,
		}
		if !n.LastSample.IsZero() {
			row["sample_age_seconds"] = s.SampledAt.Sub(n.LastSample).Seconds()
			row["used_cpu"] = n.UsedCPU
			row["used_memory_mb"] = n.UsedMemory
			row["in_flight"] = n.InFlight
			if n.CPUs > 0 {
				row["cpu_utilization"] = n.UsedCPU / n.CPUs
			}
			if n.Memory > 0 {
				row["memory_utilization"] = float64(n.UsedMemory) / float64(n.Memory)
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func flavors(s ic.ControllerStats) []map[string]any {
	names := make([]string, 0, len(s.ByFlavor))
	for name := range s.ByFlavor {
		names = append(names, name)
	}
	sort.Strings(names)
	rows := make([]map[string]any, 0, len(names))
	for _, name := range names {
		p, f := s.ByFlavor[name], s.Flavors[name]
		rows = append(rows, map[string]any{
			"name":              name,
			"nodes":             counts(p.Counts),
			"capacity":          counts(p.Capacity),
			"resources":         resources(*p),
			"selected_total":    f.Selected,
			"provisioned_total": f.Provisioned,
			"resumed_total":     f.Resumed,
			"failed_total":      f.Failed,
			"boot_duration":     shared.Seconds(f.Boot),
		})
	}
	return rows
}

func observation(s ic.ControllerStats) map[string]any {
	o := s.Observation
	lb := map[string]any{"configured": s.LBConfigured, "available": o.LBAvailable}
	energy := map[string]any{"meter": s.PowerMeter, "available": o.EnergyOK}
	cost := map[string]any{"meter": s.CostMeter, "available": o.CostOK}
	row := map[string]any{
		"total":            s.ObserveCount,
		"last_observed_at": shared.Timestamp(o.At),
		"lb":               lb,
		"energy":           energy,
		"cost":             cost,
	}
	if o.At.IsZero() {
		return row
	}
	row["age_seconds"] = s.SampledAt.Sub(o.At).Seconds()
	row["duration_seconds"] = o.Duration.Seconds()
	row["reset_interval"] = o.Reset
	row["discovery_ok"] = o.DiscoveryOK
	row["state_version"] = o.StateVersion
	row["workers"] = map[string]int{
		"expected": o.Expected,
		"sampled":  o.Sampled,
		"failed":   o.Expected - o.Sampled,
	}
	row["cpu_utilization"] = o.CPU
	row["memory_utilization"] = o.Memory
	if o.LBAvailable {
		lb["traffic"] = o.Traffic
	}
	if o.EnergyOK {
		energy["interval_kwh"] = o.EnergyKWh
	}
	if o.CostOK {
		cost["interval_allocation_cost"] = o.Cost
	}
	return row
}
