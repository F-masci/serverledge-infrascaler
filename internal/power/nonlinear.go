package power

import (
	"fmt"
	"math"
)

// NonlinearEstimator models node IT power with the empirical CPU curve of
// Fan, Weber & Barroso, "Power Provisioning for a Warehouse-sized Computer",
// ISCA 2007, §3.2 and Fig. 2, https://doi.org/10.1145/1250662.1250665.
//
//	P(u) = idle + (busy - idle) * clamp(2*u - u^r, 0, 1)
//
// The authors minimized squared error per machine class. Their example r=1.4
// is reused here without an N2 refit. At r=1 this is the linear model.
// The 20/60 W fallback endpoints come from meter.go. To recalibrate, measure
// idle and full-load node watts, then fit r >= 1 to synchronized CPU and power
// samples at intermediate loads and validate on independent workloads.
type NonlinearEstimator struct {
	IdleWatts float64
	BusyWatts float64
	ExponentR float64
}

// NewNonlinearEstimator validates and constructs a Fan-Barroso nonlinear estimator.
func NewNonlinearEstimator(idleWatts, busyWatts, exponentR float64) (*NonlinearEstimator, error) {
	if idleWatts == 0 && busyWatts == 0 {
		idleWatts = DefaultIdleWatts
		busyWatts = DefaultBusyWatts
	}
	if exponentR <= 0 {
		exponentR = DefaultExponentR
	}
	if idleWatts < 0 || busyWatts < 0 {
		return nil, fmt.Errorf("power watts must be >= 0 (idle=%v, busy=%v)", idleWatts, busyWatts)
	}
	if busyWatts < idleWatts {
		return nil, fmt.Errorf("busy_watts (%v) must be >= idle_watts (%v)", busyWatts, idleWatts)
	}
	if exponentR < 1.0 {
		return nil, fmt.Errorf("exponent_r (%v) must be >= 1.0", exponentR)
	}
	return &NonlinearEstimator{
		IdleWatts: idleWatts,
		BusyWatts: busyWatts,
		ExponentR: exponentR,
	}, nil
}

func (e *NonlinearEstimator) Kind() SourceKind    { return SourceNonlinear }
func (e *NonlinearEstimator) ProfileName() string { return "custom" }

func (e *NonlinearEstimator) Estimate(sample Sample) (float64, *Breakdown, error) {
	u := clamp01(sample.CPUUtil)
	factor := 2.0*u - math.Pow(u, e.ExponentR)
	if factor < 0 {
		factor = 0
	}
	if factor > 1 {
		factor = 1
	}
	dynamic := (e.BusyWatts - e.IdleWatts) * factor
	total := e.IdleWatts + dynamic
	return total, &Breakdown{
		BaseWatts: round4(e.IdleWatts),
		CPUWatts:  round4(dynamic),
	}, nil
}
