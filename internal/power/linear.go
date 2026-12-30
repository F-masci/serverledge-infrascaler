package power

import "fmt"

// LinearEstimator implements the baseline linear CPU utilization power model:
//
//	P(u) = IdleWatts + (BusyWatts - IdleWatts) * clamp(u, 0, 1)
//
// References:
//   - X. Fan, W.-D. Weber, and L. A. Barroso, "Power Provisioning for a Warehouse-sized Computer",
//     Proc. 34th ACM/IEEE ISCA (2007), DOI: 10.1145/1250662.1250665.
//     Establishes the linear utilization model as the first-order approximation of server power
//     (corresponding to r = 1 in the empirical Fan-Barroso curve).
//   - "Calculating Software's Energy Use and Carbon Emissions: A Survey of the State of Art,
//     Challenges, and the Way Ahead", arXiv:2506.09683 (2025).
//     Classifies linear min/max utilization interpolation as the standard black-box baseline
//     when hardware telemetry is unavailable.
type LinearEstimator struct {
	IdleWatts float64
	BusyWatts float64
}

// NewLinearEstimator validates and constructs a LinearEstimator.
func NewLinearEstimator(idleWatts, busyWatts float64) (*LinearEstimator, error) {
	if idleWatts == 0 && busyWatts == 0 {
		idleWatts = DefaultIdleWatts
		busyWatts = DefaultBusyWatts
	}
	if idleWatts < 0 || busyWatts < 0 {
		return nil, fmt.Errorf("power watts must be >= 0 (idle=%v, busy=%v)", idleWatts, busyWatts)
	}
	if busyWatts < idleWatts {
		return nil, fmt.Errorf("busy_watts (%v) must be >= idle_watts (%v)", busyWatts, idleWatts)
	}
	return &LinearEstimator{
		IdleWatts: idleWatts,
		BusyWatts: busyWatts,
	}, nil
}

func (e *LinearEstimator) Kind() SourceKind    { return SourceLinear }
func (e *LinearEstimator) ProfileName() string { return "custom" }

func (e *LinearEstimator) Estimate(sample Sample) (float64, *Breakdown, error) {
	u := clamp01(sample.CPUUtil)
	dynamic := (e.BusyWatts - e.IdleWatts) * u
	total := e.IdleWatts + dynamic
	return total, &Breakdown{
		BaseWatts: round4(e.IdleWatts),
		CPUWatts:  round4(dynamic),
	}, nil
}
