package power

import "fmt"

// ResourceEstimator estimates IT watts from guest CPU, occupied GiB and
// read + write MiB/s.
//
//	P = base + cpu*u + memory*usedGiB + disk*(readMiBs + writeMiBs)
//
// Methodological references: Kansal et al., "Virtual Machine Power Metering
// and Provisioning", SoCC 2010, https://doi.org/10.1145/1807128.1807136,
// and Sangha, "Energy Estimation for Virtual Servers Using Resource Utilization
// and Machine Learning", https://arxiv.org/abs/2509.09991.
//
// This project uses an additive approximation. Without explicit coefficients,
// the default base and CPU slope are 20 W and 40 W (busy minus idle), disk is
// disabled and memory reuses CCF's 0.392 W/GB on occupied GiB rather than
// allocated capacity. See https://www.cloudcarbonfootprint.org/docs/methodology/
// No local regression was performed. To calibrate, vary CPU, RAM and I/O
// independently, align samples with measured watts on the same time windows,
// fit nonnegative coefficients including the intercept and test on held-out data.
type ResourceEstimator struct {
	BaseWatts        float64
	CPUWattsPerUtil  float64
	MemWattsPerGB    float64
	DiskWattsPerMBps float64
}

// NewResourceEstimator validates and constructs a ResourceEstimator.
func NewResourceEstimator(cfg Config) (*ResourceEstimator, error) {
	baseW := cfg.BaseWatts
	cpuW := cfg.CPUWattsPerUtil
	if baseW == 0 && cpuW == 0 {
		baseW = cfg.IdleWatts
		if baseW == 0 {
			baseW = DefaultIdleWatts
		}
		if cfg.BusyWatts > baseW {
			cpuW = cfg.BusyWatts - baseW
		} else {
			cpuW = DefaultBusyWatts - DefaultIdleWatts
		}
	}
	memW := cfg.MemWattsPerGB
	if memW == 0 {
		memW = DefaultMemWattsGB
	}
	diskW := cfg.DiskWattsPerMBps
	if baseW < 0 || cpuW < 0 || memW < 0 || diskW < 0 {
		return nil, fmt.Errorf("resource power coefficients must be >= 0")
	}
	return &ResourceEstimator{
		BaseWatts:        baseW,
		CPUWattsPerUtil:  cpuW,
		MemWattsPerGB:    memW,
		DiskWattsPerMBps: diskW,
	}, nil
}

func (e *ResourceEstimator) Kind() SourceKind    { return SourceResource }
func (e *ResourceEstimator) ProfileName() string { return "resource" }

func (e *ResourceEstimator) Estimate(sample Sample) (float64, *Breakdown, error) {
	u := clamp01(sample.CPUUtil)
	cpuW := e.CPUWattsPerUtil * u

	memGB := sample.MemUsedGB
	if memGB < 0 {
		memGB = 0
	}
	memW := e.MemWattsPerGB * memGB

	ioMBs := sample.DiskReadMBs + sample.DiskWriteMBs
	if ioMBs < 0 {
		ioMBs = 0
	}
	ioW := e.DiskWattsPerMBps * ioMBs

	total := e.BaseWatts + cpuW + memW + ioW
	return total, &Breakdown{
		BaseWatts:   round4(e.BaseWatts),
		CPUWatts:    round4(cpuW),
		MemoryWatts: round4(memW),
		IOWatts:     round4(ioW),
	}, nil
}
