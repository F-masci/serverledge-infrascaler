package monitoring

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

// Report a missing reading as null when containers exist but none were measured.
func buildPoolMemory(p worker.PoolMemory) contract.PoolMemory {
	group := func(m worker.MemoryUsage) contract.MemoryGroup {
		v := contract.MemoryGroup{Containers: m.Containers, Measured: m.Measured}
		if m.Measured > 0 || m.Containers == 0 {
			v.Bytes = &m.Bytes
		}
		if m.Measured > 0 {
			v.Oldest = shared.Timestamp(m.Oldest)
		}
		return v
	}
	return contract.PoolMemory{Busy: group(p.Busy), Warm: group(p.Warm)}
}

// Expose the most recent background sample without reading the host on the HTTP path.
func buildUsage(u *worker.ResourceUsage) *contract.Usage {
	if u == nil {
		return nil
	}
	v := &contract.Usage{
		SampledAt: u.SampledAt.UTC(), IntervalMS: u.Interval.Milliseconds(),
		CollectionMS: float64(u.CollectionTime) / float64(time.Millisecond),
		Stale:        u.Stale(time.Now()), Errors: u.Errors, DockerReads: u.DockerReads,
		LoadAverage: u.LoadAverage, Containers: buildPoolMemory(u.Containers),
	}
	if c := u.CPU; c.Available {
		v.CPU = &contract.CPU{
			Cores:           c.Cores,
			IntervalSeconds: c.Interval.Seconds(),
			Busy:            c.Busy,
			User:            c.User,
			System:          c.System,
			IOWait:          c.IOWait,
		}
	}
	if m := u.Memory; u.MemoryAvailable && m.TotalBytes > 0 && m.AvailableBytes <= m.TotalBytes {
		v.Memory = &contract.Memory{
			Total:     m.TotalBytes,
			Available: m.AvailableBytes,
			Used:      m.TotalBytes - m.AvailableBytes,
		}
	}
	return v
}

// Summarize the retained exclusive warm profiles for one function.
func buildProfile(p worker.ProfileStats) *contract.Profile {
	if p.Valid == 0 && p.Invalid == 0 {
		return nil
	}
	return &contract.Profile{
		Valid: p.Valid, Invalid: p.Invalid,
		User: shared.Seconds(p.User), Kernel: shared.Seconds(p.Kernel), Overhead: shared.Seconds(p.Overhead),
		PageFaults: buildCount(p.PageFaults), Cores: p.MeanCores, Efficiency: p.MeanEfficiency,
	}
}
