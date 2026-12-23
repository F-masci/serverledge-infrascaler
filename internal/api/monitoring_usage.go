package api

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type MonitoringUsage struct {
	SampledAt    time.Time            `json:"sampled_at"`
	IntervalMS   int64                `json:"interval_ms"`
	CollectionMS float64              `json:"collection_ms"`
	Stale        bool                 `json:"stale"`
	Errors       int                  `json:"errors"`
	DockerReads  int                  `json:"docker_reads"`
	CPU          *MonitoringCPU       `json:"cpu"`
	Memory       *MonitoringMemory    `json:"memory"`
	LoadAverage  []float64            `json:"load_average"`
	Containers   MonitoringPoolMemory `json:"containers"`
}
type MonitoringCPU struct {
	Cores           int     `json:"logical_cpus"`
	IntervalSeconds float64 `json:"interval_seconds"`
	Busy            float64 `json:"usage_ratio"`
	User            float64 `json:"user_ratio"`
	System          float64 `json:"system_ratio"`
	IOWait          float64 `json:"iowait_ratio"`
}
type MonitoringMemory struct {
	Total     uint64 `json:"total_bytes"`
	Available uint64 `json:"available_bytes"`
	Used      uint64 `json:"used_bytes"`
}

type MonitoringPoolMemory struct {
	Busy MonitoringMemoryGroup `json:"busy"`
	Warm MonitoringMemoryGroup `json:"warm"`
}
type MonitoringMemoryGroup struct {
	Containers int        `json:"containers"`
	Measured   int        `json:"measured"`
	Bytes      *uint64    `json:"measured_bytes"`
	Oldest     *time.Time `json:"oldest_sample_at"`
}

func monitoringPoolMemory(p worker.PoolMemory) MonitoringPoolMemory {
	group := func(m worker.MemoryUsage) MonitoringMemoryGroup {
		v := MonitoringMemoryGroup{Containers: m.Containers, Measured: m.Measured}
		if m.Measured > 0 || m.Containers == 0 {
			v.Bytes = &m.Bytes
		}
		if m.Measured > 0 {
			at := m.Oldest.UTC()
			v.Oldest = &at
		}
		return v
	}
	return MonitoringPoolMemory{Busy: group(p.Busy), Warm: group(p.Warm)}
}

func monitoringUsage(u *worker.ResourceUsage) *MonitoringUsage {
	if u == nil {
		return nil
	}
	v := &MonitoringUsage{
		SampledAt: u.SampledAt.UTC(), IntervalMS: u.Interval.Milliseconds(),
		CollectionMS: float64(u.CollectionTime) / float64(time.Millisecond),
		Stale:        u.Stale(time.Now()), Errors: u.Errors, DockerReads: u.DockerReads,
		LoadAverage: u.LoadAverage, Containers: monitoringPoolMemory(u.Containers),
	}
	if c := u.CPU; c.Available {
		v.CPU = &MonitoringCPU{Cores: c.Cores, IntervalSeconds: c.Interval.Seconds(), Busy: c.Busy, User: c.User, System: c.System, IOWait: c.IOWait}
	}
	if m := u.Memory; u.MemoryAvailable {
		v.Memory = &MonitoringMemory{Total: m.TotalBytes, Available: m.AvailableBytes, Used: m.TotalBytes - m.AvailableBytes}
	}
	return v
}

type MonitoringProfile struct {
	Valid      uint64             `json:"valid_total"`
	Invalid    uint64             `json:"invalid_total"`
	User       MonitoringDuration `json:"cpu_user"`
	Kernel     MonitoringDuration `json:"cpu_kernel"`
	Overhead   MonitoringDuration `json:"container_profiling_overhead"`
	PageFaults MonitoringCount    `json:"page_faults"`
	Cores      float64            `json:"mean_cpu_cores"`
	Efficiency float64            `json:"mean_cpu_efficiency_ratio"`
}

func monitoringProfile(p worker.ProfileStats) *MonitoringProfile {
	if p.Valid == 0 && p.Invalid == 0 {
		return nil
	}
	return &MonitoringProfile{
		Valid: p.Valid, Invalid: p.Invalid,
		User: monitoringDuration(p.User), Kernel: monitoringDuration(p.Kernel), Overhead: monitoringDuration(p.Overhead),
		PageFaults: monitoringCount(p.PageFaults), Cores: p.MeanCores, Efficiency: p.MeanEfficiency,
	}
}
