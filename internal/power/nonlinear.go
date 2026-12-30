package power

import (
	"fmt"
	"math"
)

// NonlinearEstimator implements the empirical sub-linear CPU utilization power model
// introduced by Google researchers in:
//
//   - X. Fan, W.-D. Weber, and L. A. Barroso, "Power Provisioning for a Warehouse-sized Computer",
//     Proc. 34th ACM/IEEE International Symposium on Computer Architecture (ISCA '07), pp. 13-23,
//     DOI: 10.1145/1250662.1250665.
//
// Model formulation:
//
//	P(u) = IdleWatts + (BusyWatts - IdleWatts) * (2*u - u^r)
//
// Rationale from the paper:
// Empirical measurements across thousands of production servers showed that power rises
// steeper than linear at low-to-moderate CPU utilization (because waking cores, caches,
// and frequency scaling draw significant power early) and flattens near full utilization.
// Setting r = 1.4 minimizes the calibration error across x86 server workloads (r = 1 reduces
// to the linear model).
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
