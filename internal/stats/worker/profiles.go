package worker

import (
	"math"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// Profiles are optional. Retain only scalar measurements from existing
// exclusive warm profiles, never the execution result or container ID.
const maxProfileSamples = 32

type profileSample struct {
	user, kernel, overhead time.Duration
	cores, efficiency      float64
	faults                 uint64
	hasFaults              bool
}

type profileWindow struct {
	valid, invalid uint64
	samples        window.Ring[profileSample]
}

func (w *profileWindow) record(e Execution, size int) {
	p := e.Profile
	if p == nil || !p.Enabled || !e.Warm || !e.Success {
		return
	}
	if !p.Valid || !p.Collected || !p.ExclusiveContainer || e.Duration <= 0 || e.ConfiguredCPUs <= 0 {
		w.invalid++
		return
	}
	cores := (float64(p.CPUUsageUserDeltaNs) + float64(p.CPUUsageKernelDeltaNs)) / float64(time.Second) / e.Duration
	efficiency := cores / e.ConfiguredCPUs
	if math.IsNaN(efficiency) || math.IsInf(efficiency, 0) {
		w.invalid++
		return
	}
	w.valid++
	w.samples.Add(profileSample{
		user: time.Duration(p.CPUUsageUserDeltaNs), kernel: time.Duration(p.CPUUsageKernelDeltaNs),
		overhead: time.Duration(p.ProfilingTotalOverheadMs * float64(time.Millisecond)),
		cores:    cores, efficiency: efficiency,
		faults: p.PageFaultsDelta, hasFaults: p.PageFaultsAvailable,
	}, min(size, maxProfileSamples))
}

type ProfileStats struct {
	Valid, Invalid            uint64
	User, Kernel, Overhead    window.DurationStats
	MeanCores, MeanEfficiency float64
	PageFaults                CountStats
}

func (w profileWindow) stats() ProfileStats {
	v := ProfileStats{Valid: w.valid, Invalid: w.invalid}
	for _, p := range w.samples.Values() {
		v.User.Observe(p.user)
		v.Kernel.Observe(p.kernel)
		v.Overhead.Observe(p.overhead)
		v.MeanCores += p.cores
		v.MeanEfficiency += p.efficiency
		if p.hasFaults {
			v.PageFaults.observe(p.faults)
		}
	}
	if n := len(w.samples.Values()); n > 0 {
		v.MeanCores /= float64(n)
		v.MeanEfficiency /= float64(n)
	}
	return v
}
