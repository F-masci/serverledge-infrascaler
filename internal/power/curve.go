package power

import (
	"fmt"
	"runtime"
	"strings"
)

type curveEstimator struct {
	profile       MachineProfile
	vcpus         int
	memWattsPerGB float64
}

func newCurveEstimator(cfg Config) (curveEstimator, error) {
	profName := strings.TrimSpace(cfg.Profile)
	if profName == "" {
		profName = DefaultGCPProfile
	}

	var prof MachineProfile
	if strings.EqualFold(profName, "custom") {
		idle := cfg.IdleWatts
		busy := cfg.BusyWatts
		if idle == 0 && busy == 0 {
			idle = DefaultIdleWatts
			busy = DefaultBusyWatts
		}
		if idle < 0 || busy < idle {
			return curveEstimator{}, fmt.Errorf("invalid custom profile watts: idle=%v busy=%v", idle, busy)
		}
		prof = MachineProfile{
			Name:         "custom",
			DefaultVCPUs: 1, // idle/busy are already node-level watts
			CurvePerVCPU: []CurvePoint{
				{Util: 0.0, Watts: idle},
				{Util: 1.0, Watts: busy},
			},
			MemWattsPerGB: cfg.MemWattsPerGB,
		}
	} else {
		p, ok := LookupGCPProfile(profName)
		if !ok {
			return curveEstimator{}, fmt.Errorf("unknown power profile %q (expected gcp:n2, gcp:n2-ice-lake, gcp:n2-standard-*, or custom)", profName)
		}
		prof = p
	}

	memWatts := cfg.MemWattsPerGB
	if memWatts <= 0 {
		memWatts = prof.MemWattsPerGB
	}

	vcpus := cfg.VCPUs
	if prof.Name == "custom" {
		vcpus = 1
	} else if vcpus <= 0 {
		vcpus = prof.DefaultVCPUs
	}

	return curveEstimator{
		profile:       prof,
		vcpus:         vcpus,
		memWattsPerGB: memWatts,
	}, nil
}

func (e *curveEstimator) ProfileName() string { return e.profile.Name }

func (e *curveEstimator) Estimate(sample Sample) (float64, *Breakdown, error) {
	u := clamp01(sample.CPUUtil)

	vcpus := e.vcpus
	if vcpus <= 0 {
		vcpus = sample.VCPUs
	}
	if vcpus <= 0 {
		vcpus = runtime.NumCPU()
	}

	idlePerVCPU := interpolateCurve(e.profile.CurvePerVCPU, 0)
	wattsPerVCPU := interpolateCurve(e.profile.CurvePerVCPU, u)

	baseW := idlePerVCPU * float64(vcpus)
	cpuDynW := (wattsPerVCPU - idlePerVCPU) * float64(vcpus)
	if cpuDynW < 0 {
		cpuDynW = 0
	}

	// Charge allocated memory, falling back to used memory if necessary.
	memGB := sample.MemTotalGB
	if memGB <= 0 {
		memGB = sample.MemUsedGB
	}
	memW := 0.0
	if memGB > 0 && e.memWattsPerGB > 0 {
		memW = memGB * e.memWattsPerGB
	}

	total := baseW + cpuDynW + memW
	return total, &Breakdown{
		BaseWatts:   round4(baseW),
		CPUWatts:    round4(cpuDynW),
		MemoryWatts: round4(memW),
	}, nil
}

func interpolateCurve(points []CurvePoint, u float64) float64 {
	if len(points) == 0 {
		return 0
	}
	if u <= points[0].Util {
		return points[0].Watts
	}
	last := points[len(points)-1]
	if u >= last.Util {
		return last.Watts
	}
	for i := 1; i < len(points); i++ {
		p0, p1 := points[i-1], points[i]
		if u <= p1.Util {
			span := p1.Util - p0.Util
			if span <= 0 {
				return p1.Watts
			}
			t := (u - p0.Util) / span
			return p0.Watts + t*(p1.Watts-p0.Watts)
		}
	}
	return last.Watts
}
