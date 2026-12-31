package power

import "fmt"

// LinearEstimator interpolates node IT power from the CPU busy fraction u.
//
//	P(u) = idle + (busy - idle) * u
//
// Fan, Weber & Barroso, "Power Provisioning for a Warehouse-sized Computer",
// ISCA 2007, §3.2 and Fig. 2, https://doi.org/10.1145/1250662.1250665.
// The paper motivates the line. The 20 W and 60 W defaults are project
// placeholders. No host-specific fit was performed. For calibration,
// average steady-state watts at idle and full load on the same measurement
// domain and supply those node-level values as idle_watts and busy_watts.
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
