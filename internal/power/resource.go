package power

import "fmt"

// ResourceEstimator implements an additive multi-resource VM power model relying exclusively
// on unprivileged guest-OS telemetry (/proc/stat, /proc/meminfo, /proc/diskstats):
//
//	P = BaseWatts + CPUWattsPerUtil*u + MemWattsPerGB*MemUsedGB + DiskWattsPerMBps*(ReadMBs+WriteMBs)
//
// References:
//   - A. Kansal, F. Zhao, J. Liu, N. Kothari, and A. A. Bhattacharya, "Virtual Machine Power
//     Metering and Provisioning" (Joulemeter), Proc. 1st ACM Symposium on Cloud Computing
//     (SoCC '10), pp. 39-50, DOI: 10.1145/1807128.1807136.
//     Establishes additive decomposition of VM power across CPU, memory, and disk I/O
//     when VMs share physical hosts without per-VM hardware power sensors.
//   - A. Sangha, "Energy Estimation for Virtual Servers Using Resource Utilization and
//     Machine Learning", arXiv:2509.09991 (2025).
//     Demonstrates that guest-only OS metrics (CPU, memory, storage I/O) suffice to predict
//     host RAPL package energy accurately without privileged hypervisor access.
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
