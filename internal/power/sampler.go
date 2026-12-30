package power

import (
	"context"
	"runtime"
	"time"

	"github.com/serverledge-faas/serverledge/internal/profiling"
)

const bytesPerGiB = 1024.0 * 1024.0 * 1024.0

// RunSampler runs a standalone background loop that feeds OS resource samples into meter.
// Use this only when node.SampleResources is disabled (monitoring.resource_sample_ms == 0).
func RunSampler(ctx context.Context, meter Meter, interval time.Duration) {
	if meter == nil || interval <= 0 {
		return
	}
	disk := NewDiskSampler()
	var prev profiling.NodeResourceSnapshot
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for ctx.Err() == nil {
		cur := profiling.ReadNodeUsage()
		sample := SampleFromSnapshots(prev, cur, disk)
		prev = cur
		meter.Update(sample)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// SampleFromSnapshots builds a power.Sample from two consecutive NodeResourceSnapshots.
func SampleFromSnapshots(prev, cur profiling.NodeResourceSnapshot, disk *DiskSampler) Sample {
	ts := cur.ReadAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	s := Sample{
		Timestamp: ts,
		VCPUs:     cur.CPU.AvailableCPUs,
	}
	if s.VCPUs <= 0 {
		s.VCPUs = runtime.NumCPU()
	}

	if prev.CPUAvailable && cur.CPUAvailable && cur.ReadAt.After(prev.ReadAt) {
		s.CPUUtil = cpuBusyFraction(prev.CPU, cur.CPU)
	}

	if cur.MemoryAvailable && cur.Memory.TotalBytes > 0 {
		s.MemTotalGB = float64(cur.Memory.TotalBytes) / bytesPerGiB
		if cur.Memory.AvailableBytes <= cur.Memory.TotalBytes {
			s.MemUsedGB = float64(cur.Memory.TotalBytes-cur.Memory.AvailableBytes) / bytesPerGiB
		}
	}

	if disk != nil {
		s.DiskReadMBs, s.DiskWriteMBs = disk.SampleMBs(ts)
	}
	return s
}

func cpuBusyFraction(a, b profiling.NodeCPUStatSnapshot) float64 {
	before := [...]uint64{a.UserTicks, a.NiceTicks, a.KernelTicks, a.IRQTicks, a.SoftIRQTicks, a.IdleTicks, a.IOWaitTicks, a.StealTicks}
	after := [...]uint64{b.UserTicks, b.NiceTicks, b.KernelTicks, b.IRQTicks, b.SoftIRQTicks, b.IdleTicks, b.IOWaitTicks, b.StealTicks}
	var total float64
	for i, v := range before {
		if after[i] < v {
			return 0
		}
		after[i] -= v
		total += float64(after[i])
	}
	if total <= 0 {
		return 0
	}
	busy := float64(after[0] + after[1] + after[2] + after[3] + after[4])
	return clamp01(busy / total)
}
