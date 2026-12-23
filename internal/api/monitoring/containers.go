package monitoring

import (
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

type Function struct {
	Profile    *Profile   `json:"resource_profile,omitempty"`
	Function   string     `json:"function"`
	Generation uint64     `json:"generation"`
	Workload   Workload   `json:"workload"`
	Containers Containers `json:"containers"`
}

type Workload struct {
	Submissions     uint64 `json:"submissions_total"`
	Successes       uint64 `json:"local_success_total"`
	Failures        uint64 `json:"local_failure_total"`
	WarmStarts      uint64 `json:"warm_starts_total"`
	ColdStarts      uint64 `json:"cold_starts_total"`
	Drops           uint64 `json:"drops_total"`
	Offloads        uint64 `json:"offloads_total"`
	OffloadFailures uint64 `json:"offload_failures_total"`
}

type Count struct {
	Count int     `json:"count"`
	Sum   uint64  `json:"sum"`
	Min   uint64  `json:"min"`
	Max   uint64  `json:"max"`
	Mean  float64 `json:"mean"`
}

func buildCount(v worker.CountStats) Count {
	return Count{Count: v.Count, Sum: v.Sum, Min: v.Min, Max: v.Max, Mean: v.Mean()}
}

type Containers struct {
	Utilization           float64         `json:"utilization_ratio"`
	PrewarmEffectiveness  *float64        `json:"prewarm_effectiveness_ratio"`
	Created               uint64          `json:"created_total"`
	ColdCreated           uint64          `json:"cold_created_total"`
	PrewarmCreated        uint64          `json:"prewarm_created_total"`
	CreationFailures      uint64          `json:"creation_failures_total"`
	Destroyed             uint64          `json:"destroyed_total"`
	DestructionFailures   uint64          `json:"destruction_failures_total"`
	Expired               uint64          `json:"expired_total"`
	Evicted               uint64          `json:"evicted_total"`
	Removed               uint64          `json:"removed_total"`
	Shutdown              uint64          `json:"shutdown_total"`
	PrewarmRequested      uint64          `json:"prewarm_requested_total"`
	PrewarmFailures       uint64          `json:"prewarm_failures_total"`
	PrewarmUsed           uint64          `json:"prewarm_used_total"`
	PrewarmUsedDestroyed  uint64          `json:"prewarm_used_destroyed_total"`
	PrewarmUnused         uint64          `json:"prewarm_unused_total"`
	EvictedMB             uint64          `json:"evicted_mb_total"`
	EvictedUnused         uint64          `json:"evicted_unused_total"`
	Creation              shared.Duration `json:"creation_time"`
	FirstUse              shared.Duration `json:"time_to_first_use"`
	Lifetime              shared.Duration `json:"lifetime"`
	Idle                  shared.Duration `json:"idle_time"`
	Busy                  shared.Duration `json:"busy_time"`
	IdleAtEviction        shared.Duration `json:"idle_at_eviction"`
	Invocations           Count           `json:"invocations_per_container"`
	Reuses                Count           `json:"reuses_per_container"`
	InvocationsAtEviction Count           `json:"invocations_at_eviction"`
}

func buildContainers(c worker.ContainerStats) Containers {
	v := Containers{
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
		Creation:              shared.Seconds(c.Creation),
		FirstUse:              shared.Seconds(c.FirstUse),
		Lifetime:              shared.Seconds(c.Lifetime),
		Idle:                  shared.Seconds(c.Idle),
		Busy:                  shared.Seconds(c.Busy),
		IdleAtEviction:        shared.Seconds(c.IdleAtEviction),
		Invocations:           buildCount(c.Invocations),
		Reuses:                buildCount(c.Reuses),
		InvocationsAtEviction: buildCount(c.InvocationsAtEviction),
	}
	if total := c.PrewarmUsedDestroyed + c.PrewarmUnused; total > 0 {
		ratio := float64(c.PrewarmUsedDestroyed) / float64(total)
		v.PrewarmEffectiveness = &ratio
	}
	return v
}
