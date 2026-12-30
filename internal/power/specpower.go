package power

import (
	"fmt"
	"runtime"
	"strings"
)

// SPECpowerEstimator implements the cloud VM power estimation methodology used when
// physical hardware counters are hidden by the hypervisor:
//
//	P_total(u) = PUE * ( vCPUs * f_SPECpower(u) + MemGB * k_DRAM )
//
// where f_SPECpower(u) is the piecewise-linear interpolation across SPECpower_ssj anchor
// points (0%, 10%, 50%, 100% CPU utilization) scaled per vCPU, k_DRAM (~0.392 W/GB) accounts
// for allocated DRAM power, and PUE optionally scales IT power to datacenter facility power.
//
// References:
//   - I. Schneider and T. Mattia, "Carbon accounting in the Cloud: a methodology for allocating
//     emissions across data center users", Google, arXiv:2406.09645 (2024).
//     Describes Google Cloud's resource-proportional allocation of machine energy (vCPU, RAM,
//     idle + dynamic shares) and datacenter PUE (~1.10 fleet average).
//   - "Calculating Software's Energy Use and Carbon Emissions: A Survey of the State of Art,
//     Challenges, and the Way Ahead", arXiv:2506.09683 (2025).
//     Reviews SPECpower-derived cloud VM curves (Teads Engineering, Cloud Carbon Footprint,
//     Cloud Jewels, Boavizta) for multi-tenant public cloud instances without RAPL access.
type SPECpowerEstimator struct {
	profile       MachineProfile
	vcpus         int
	memWattsPerGB float64
}

// NewSPECpowerEstimator builds a SPECpowerEstimator from cfg.
// If cfg.Profile matches a known GCP profile, its per-vCPU curve is used.
// If cfg.Profile is "custom", a 2-point curve is constructed from IdleWatts and BusyWatts.
func NewSPECpowerEstimator(cfg Config) (*SPECpowerEstimator, error) {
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
			return nil, fmt.Errorf("invalid custom specpower watts: idle=%v busy=%v", idle, busy)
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
			return nil, fmt.Errorf("unknown power profile %q (expected gcp:n2, gcp:n2-standard-*, or custom)", profName)
		}
		prof = p
	}

	memWatts := cfg.MemWattsPerGB
	if memWatts <= 0 {
		memWatts = prof.MemWattsPerGB
	}

	vcpus := cfg.VCPUs
	if vcpus <= 0 {
		vcpus = prof.DefaultVCPUs
	}

	return &SPECpowerEstimator{
		profile:       prof,
		vcpus:         vcpus,
		memWattsPerGB: memWatts,
	}, nil
}

func (e *SPECpowerEstimator) Kind() SourceKind    { return SourceSPECpower }
func (e *SPECpowerEstimator) ProfileName() string { return e.profile.Name }

func (e *SPECpowerEstimator) Estimate(sample Sample) (float64, *Breakdown, error) {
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

	// Cloud Carbon Footprint / Boavizta attribute DRAM power to allocated RAM (MemTotalGB).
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
