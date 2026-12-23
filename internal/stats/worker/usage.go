package worker

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/profiling"
)

type CPUUsage struct {
	Available                  bool
	Cores                      int
	Busy, User, System, IOWait float64
	Interval                   time.Duration
}

// CPUUsageBetween returns fractions of host/VM ticks. Linux already includes
// guest time in user and nice. I/O wait and steal are not local execution.
func CPUUsageBetween(previous, current profiling.NodeResourceSnapshot) CPUUsage {
	a, b := previous.CPU, current.CPU
	u := CPUUsage{Cores: b.AvailableCPUs}
	if !previous.CPUAvailable || !current.CPUAvailable || a.AvailableCPUs != b.AvailableCPUs || !current.ReadAt.After(previous.ReadAt) {
		return u
	}
	before := [...]uint64{a.UserTicks, a.NiceTicks, a.KernelTicks, a.IRQTicks, a.SoftIRQTicks, a.IdleTicks, a.IOWaitTicks, a.StealTicks}
	after := [...]uint64{b.UserTicks, b.NiceTicks, b.KernelTicks, b.IRQTicks, b.SoftIRQTicks, b.IdleTicks, b.IOWaitTicks, b.StealTicks}
	var total float64
	for i, v := range before {
		if after[i] < v {
			return u
		}
		after[i] -= v
		total += float64(after[i])
	}
	if total == 0 {
		return u
	}
	u.Available = true
	u.Interval = current.ReadAt.Sub(previous.ReadAt)
	u.User = float64(after[0]+after[1]) / total
	u.System = float64(after[2]+after[3]+after[4]) / total
	u.Busy = u.User + u.System
	u.IOWait = float64(after[6]) / total
	return u
}

type MemoryUsage struct {
	Bytes                uint64
	Containers, Measured int
	Oldest               time.Time
}
type PoolMemory struct{ Busy, Warm MemoryUsage }

type ResourceUsage struct {
	SampledAt                time.Time
	Interval, CollectionTime time.Duration
	CPU                      CPUUsage
	Memory                   profiling.NodeMemorySnapshot
	MemoryAvailable          bool
	LoadAverage              []float64
	Containers               PoolMemory
	Pools                    map[string]PoolMemory
	Errors, DockerReads      int
}

// A host reading expires after two sampling periods.
func (u *ResourceUsage) Stale(now time.Time) bool {
	return u == nil || now.Sub(u.SampledAt) > 2*u.Interval
}

// PublishUsage transfers ownership of an immutable sample to the store.
func (s *Store) PublishUsage(u *ResourceUsage) { s.usage.Store(u) }
func (s *Store) Usage() *ResourceUsage         { return s.usage.Load() }
