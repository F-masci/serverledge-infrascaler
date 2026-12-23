package monitoring

import (
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

func buildCount(v worker.CountStats) contract.Count {
	return contract.Count{Count: v.Count, Sum: v.Sum, Min: v.Min, Max: v.Max, Mean: v.Mean()}
}

func buildContainers(c worker.ContainerStats) contract.Containers {
	v := contract.Containers{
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
