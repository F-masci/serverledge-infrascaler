package monitoring

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

type Usage struct {
	SampledAt    time.Time  `json:"sampled_at"`
	IntervalMS   int64      `json:"interval_ms"`
	CollectionMS float64    `json:"collection_ms"`
	Stale        bool       `json:"stale"`
	Errors       int        `json:"errors"`
	DockerReads  int        `json:"docker_reads"`
	CPU          *CPU       `json:"cpu"`
	Memory       *Memory    `json:"memory"`
	LoadAverage  []float64  `json:"load_average"`
	Containers   PoolMemory `json:"containers"`
}
type CPU struct {
	Cores           int     `json:"logical_cpus"`
	IntervalSeconds float64 `json:"interval_seconds"`
	Busy            float64 `json:"usage_ratio"`
	User            float64 `json:"user_ratio"`
	System          float64 `json:"system_ratio"`
	IOWait          float64 `json:"iowait_ratio"`
}
type Memory struct {
	Total     uint64 `json:"total_bytes"`
	Available uint64 `json:"available_bytes"`
	Used      uint64 `json:"used_bytes"`
}

type PoolMemory struct {
	Busy MemoryGroup `json:"busy"`
	Warm MemoryGroup `json:"warm"`
}
type MemoryGroup struct {
	Containers int        `json:"containers"`
	Measured   int        `json:"measured"`
	Bytes      *uint64    `json:"measured_bytes"`
	Oldest     *time.Time `json:"oldest_sample_at"`
}

func buildPoolMemory(p worker.PoolMemory) PoolMemory {
	group := func(m worker.MemoryUsage) MemoryGroup {
		v := MemoryGroup{Containers: m.Containers, Measured: m.Measured}
		if m.Measured > 0 || m.Containers == 0 {
			v.Bytes = &m.Bytes
		}
		if m.Measured > 0 {
			at := m.Oldest.UTC()
			v.Oldest = &at
		}
		return v
	}
	return PoolMemory{Busy: group(p.Busy), Warm: group(p.Warm)}
}

func buildUsage(u *worker.ResourceUsage) *Usage {
	if u == nil {
		return nil
	}
	v := &Usage{
		SampledAt: u.SampledAt.UTC(), IntervalMS: u.Interval.Milliseconds(),
		CollectionMS: float64(u.CollectionTime) / float64(time.Millisecond),
		Stale:        u.Stale(time.Now()), Errors: u.Errors, DockerReads: u.DockerReads,
		LoadAverage: u.LoadAverage, Containers: buildPoolMemory(u.Containers),
	}
	if c := u.CPU; c.Available {
		v.CPU = &CPU{Cores: c.Cores, IntervalSeconds: c.Interval.Seconds(), Busy: c.Busy, User: c.User, System: c.System, IOWait: c.IOWait}
	}
	if m := u.Memory; u.MemoryAvailable {
		v.Memory = &Memory{Total: m.TotalBytes, Available: m.AvailableBytes, Used: m.TotalBytes - m.AvailableBytes}
	}
	return v
}

type Profile struct {
	Valid      uint64          `json:"valid_total"`
	Invalid    uint64          `json:"invalid_total"`
	User       shared.Duration `json:"cpu_user"`
	Kernel     shared.Duration `json:"cpu_kernel"`
	Overhead   shared.Duration `json:"container_profiling_overhead"`
	PageFaults Count           `json:"page_faults"`
	Cores      float64         `json:"mean_cpu_cores"`
	Efficiency float64         `json:"mean_cpu_efficiency_ratio"`
}

func buildProfile(p worker.ProfileStats) *Profile {
	if p.Valid == 0 && p.Invalid == 0 {
		return nil
	}
	return &Profile{
		Valid: p.Valid, Invalid: p.Invalid,
		User: shared.Seconds(p.User), Kernel: shared.Seconds(p.Kernel), Overhead: shared.Seconds(p.Overhead),
		PageFaults: buildCount(p.PageFaults), Cores: p.MeanCores, Efficiency: p.MeanEfficiency,
	}
}
