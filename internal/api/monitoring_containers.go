package api

import "github.com/serverledge-faas/serverledge/internal/stats/worker"

type MonitoringFunction struct {
	Profile    *MonitoringProfile   `json:"resource_profile,omitempty"`
	Function   string               `json:"function"`
	Generation uint64               `json:"generation"`
	Workload   MonitoringWorkload   `json:"workload"`
	Containers MonitoringContainers `json:"containers"`
}

type MonitoringWorkload struct {
	Submissions     uint64 `json:"submissions_total"`
	Successes       uint64 `json:"local_success_total"`
	Failures        uint64 `json:"local_failure_total"`
	WarmStarts      uint64 `json:"warm_starts_total"`
	ColdStarts      uint64 `json:"cold_starts_total"`
	Drops           uint64 `json:"drops_total"`
	Offloads        uint64 `json:"offloads_total"`
	OffloadFailures uint64 `json:"offload_failures_total"`
}

type MonitoringCount struct {
	Count int     `json:"count"`
	Sum   uint64  `json:"sum"`
	Min   uint64  `json:"min"`
	Max   uint64  `json:"max"`
	Mean  float64 `json:"mean"`
}

func monitoringCount(v worker.CountStats) MonitoringCount {
	return MonitoringCount{Count: v.Count, Sum: v.Sum, Min: v.Min, Max: v.Max, Mean: v.Mean()}
}

type MonitoringContainers struct {
	Utilization           float64            `json:"utilization_ratio"`
	PrewarmEffectiveness  *float64           `json:"prewarm_effectiveness_ratio"`
	Created               uint64             `json:"created_total"`
	ColdCreated           uint64             `json:"cold_created_total"`
	PrewarmCreated        uint64             `json:"prewarm_created_total"`
	CreationFailures      uint64             `json:"creation_failures_total"`
	Destroyed             uint64             `json:"destroyed_total"`
	DestructionFailures   uint64             `json:"destruction_failures_total"`
	Expired               uint64             `json:"expired_total"`
	Evicted               uint64             `json:"evicted_total"`
	Removed               uint64             `json:"removed_total"`
	Shutdown              uint64             `json:"shutdown_total"`
	PrewarmRequested      uint64             `json:"prewarm_requested_total"`
	PrewarmFailures       uint64             `json:"prewarm_failures_total"`
	PrewarmUsed           uint64             `json:"prewarm_used_total"`
	PrewarmUsedDestroyed  uint64             `json:"prewarm_used_destroyed_total"`
	PrewarmUnused         uint64             `json:"prewarm_unused_total"`
	EvictedMB             uint64             `json:"evicted_mb_total"`
	EvictedUnused         uint64             `json:"evicted_unused_total"`
	Creation              MonitoringDuration `json:"creation_time"`
	FirstUse              MonitoringDuration `json:"time_to_first_use"`
	Lifetime              MonitoringDuration `json:"lifetime"`
	Idle                  MonitoringDuration `json:"idle_time"`
	Busy                  MonitoringDuration `json:"busy_time"`
	IdleAtEviction        MonitoringDuration `json:"idle_at_eviction"`
	Invocations           MonitoringCount    `json:"invocations_per_container"`
	Reuses                MonitoringCount    `json:"reuses_per_container"`
	InvocationsAtEviction MonitoringCount    `json:"invocations_at_eviction"`
}

func monitoringContainers(c worker.ContainerStats) MonitoringContainers {
	v := MonitoringContainers{
		Utilization:           c.Utilization(),
		Created:               c.ColdCreated + c.PrewarmCreated,
		ColdCreated:           c.ColdCreated,
		PrewarmCreated:        c.PrewarmCreated,
		CreationFailures:      c.CreationFailures,
		Destroyed:             c.Expired + c.Evicted + c.Removed + c.Shutdown,
		DestructionFailures:   c.DestructionFailures,
		Expired:               c.Expired,
		Evicted:               c.Evicted,
		Removed:               c.Removed,
		Shutdown:              c.Shutdown,
		PrewarmRequested:      c.PrewarmRequested,
		PrewarmFailures:       c.PrewarmFailures,
		PrewarmUsed:           c.PrewarmUsed,
		PrewarmUsedDestroyed:  c.PrewarmUsedDestroyed,
		PrewarmUnused:         c.PrewarmUnused,
		EvictedMB:             c.EvictedMB,
		EvictedUnused:         c.EvictedUnused,
		Creation:              monitoringDuration(c.Creation),
		FirstUse:              monitoringDuration(c.FirstUse),
		Lifetime:              monitoringDuration(c.Lifetime),
		Idle:                  monitoringDuration(c.Idle),
		Busy:                  monitoringDuration(c.Busy),
		IdleAtEviction:        monitoringDuration(c.IdleAtEviction),
		Invocations:           monitoringCount(c.Invocations),
		Reuses:                monitoringCount(c.Reuses),
		InvocationsAtEviction: monitoringCount(c.InvocationsAtEviction),
	}
	if total := c.PrewarmUsedDestroyed + c.PrewarmUnused; total > 0 {
		ratio := float64(c.PrewarmUsedDestroyed) / float64(total)
		v.PrewarmEffectiveness = &ratio
	}
	return v
}
