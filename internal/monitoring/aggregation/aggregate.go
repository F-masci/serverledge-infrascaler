// Package aggregation separates LB ingress from local worker executions.
package aggregation

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	worker "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

// Read gauges from the current sample and derive rates only over a valid source interval.
func Measure(prev, cur *model.Sample) (model.Point, map[string]*float64) {
	p := model.Point{At: cur.At}
	var dt float64
	if prev != nil && prev.Instance == cur.Instance {
		dt = cur.At.Sub(prev.At).Seconds()
	}
	s := cur.Worker
	if s == nil {
		if dt > 0 {
			measureTraffic(&p, prev, cur, dt)
		}
		return p, nil
	}
	p.Metrics = model.Metrics{
		CPU:         s.UsedCPUs,
		CPUs:        s.TotalCPUs,
		Memory:      s.BusyMemMB + s.WarmMemMB,
		BusyMB:      s.BusyMemMB,
		WarmMB:      s.WarmMemMB,
		FreeMB:      s.TotalMemMB - s.BusyMemMB - s.WarmMemMB,
		AvailableMB: s.TotalMemMB - s.BusyMemMB,
		MemoryTotal: s.TotalMemMB,
		Busy:        s.BusyContainers,
		Warm:        s.WarmContainers,
		Queue:       s.QueueLength,
		Flight:      s.InFlight,
		Draining:    s.Draining,
	}
	if u := s.ResourceUsage; u != nil && !u.Stale {
		if cpu := u.CPU; cpu != nil && cpu.Cores > 0 && cpu.Busy >= 0 && cpu.Busy <= 1 {
			p.Usage = &cpu.Busy
			p.Cores = cpu.Cores
		}
		if memory := u.Memory; memory != nil && memory.Used <= memory.Total {
			p.HostUsed = memory.Used
			p.HostTotal = memory.Total
		}
	}
	functions := functionRates(prev, s, dt)
	if dt <= 0 || prev.Worker == nil {
		return p, functions
	}
	a := prev.Worker
	// Difference each counter once. The graph and the quality window must
	// describe the same events, even when sampling intervals vary.
	valid := true
	delta := func(current, previous int64) int64 {
		if previous < 0 || current < previous {
			valid = false
			return 0
		}
		return current - previous
	}
	local := delta(s.LocalDecisions, a.LocalDecisions)
	offloads := delta(s.Offloads, a.Offloads)
	counts := model.Counts{
		Errors:     delta(s.InvocationsFail, a.InvocationsFail),
		Drops:      delta(s.Drops, a.Drops),
		Cold:       delta(s.ColdStarts, a.ColdStarts),
		Warm:       delta(s.WarmStarts, a.WarmStarts),
		Evaluated:  delta(s.SLOEvaluated, a.SLOEvaluated),
		Violations: delta(s.SLOViolated, a.SLOViolated),
	}
	counts.Executions = delta(s.InvocationsOK, a.InvocationsOK) + counts.Errors
	counts.Decisions = local + offloads + counts.Drops
	if valid {
		p.Rates = &model.Rates{
			Delta:      counts,
			Executions: float64(counts.Executions) / dt,
			Errors:     float64(counts.Errors) / dt,
			Cold:       float64(counts.Cold) / dt,
			Warm:       float64(counts.Warm) / dt,
			Drops:      float64(counts.Drops) / dt,
			Offloads:   float64(offloads) / dt,
			Violations: float64(counts.Violations) / dt,
			Evaluated:  float64(counts.Evaluated) / dt,
		}
	}
	return p, functions
}

// measureTraffic keeps ingress available when a balancer omits outcome counters.
// All three outcome rates must refer to the same set of load balancers.
func measureTraffic(p *model.Point, prev, cur *model.Sample, dt float64) {
	if cur.Ingress < prev.Ingress {
		return
	}
	ingress := float64(cur.Ingress-prev.Ingress) / dt
	p.Ingress = &ingress
	if cur.MissingOutcomes || prev.MissingOutcomes || cur.LBErrors < prev.LBErrors ||
		cur.LocalRejected < prev.LocalRejected || cur.UpstreamRejected < prev.UpstreamRejected {
		return
	}
	local := float64(cur.LocalRejected-prev.LocalRejected) / dt
	upstream := float64(cur.UpstreamRejected-prev.UpstreamRejected) / dt
	total := local + upstream
	proxy := float64(cur.LBErrors-prev.LBErrors) / dt
	p.LocalRejected, p.UpstreamRejected, p.Rejected, p.LBErrors = &local, &upstream, &total, &proxy
}

// A name can reappear after eviction with fresh counters. Its first sample
// identifies the new generation but cannot yield a completion rate.
func functionRates(prev *model.Sample, s *worker.Stats, dt float64) map[string]*float64 {
	functions := make(map[string]*float64, len(s.Functions))
	old := map[string]*worker.Function{}
	if dt > 0 && prev.Worker != nil {
		for i := range prev.Worker.Functions {
			f := &prev.Worker.Functions[i]
			old[f.Function] = f
		}
	}
	for i := range s.Functions {
		f := &s.Functions[i]
		functions[f.Function] = nil
		b := old[f.Function]
		if b == nil || f.Generation != b.Generation {
			continue
		}
		x, y := f.Workload, b.Workload
		if x.Successes >= y.Successes && x.Failures >= y.Failures {
			v := float64((x.Successes-y.Successes)+(x.Failures-y.Failures)) / dt
			functions[f.Function] = &v
		}
	}
	return functions
}

// addRate preserves the distinction between no source and a measured zero.
func addRate(total **float64, rate *float64) {
	if rate == nil {
		return
	}
	if *total == nil {
		*total = new(float64)
	}
	**total += *rate
}

// Combine online capacity and rates. Keep the full inventory as the coverage denominator.
func Zone(now time.Time, components []model.Component) model.Zone {
	z := model.Zone{Point: model.Point{At: now}}
	var busy float64
	for _, c := range components {
		if c.Kind == model.Worker {
			z.Workers++
			z.KnownCPUs += c.CPUs
			if c.State == "stale" {
				z.Stale++
			}
		} else if c.Kind == model.LB {
			z.Balancers++
		}
		if c.State != "online" {
			continue
		}
		if c.Kind == model.LB && c.Ingress != nil {
			z.IngressSources++
			if c.LBErrors != nil {
				z.OutcomeSources++
			}
			addRate(&z.Ingress, c.Ingress)
			addRate(&z.Rejected, c.Rejected)
			addRate(&z.LocalRejected, c.LocalRejected)
			addRate(&z.UpstreamRejected, c.UpstreamRejected)
			addRate(&z.LBErrors, c.LBErrors)
		}
		if c.Kind != model.Worker {
			continue
		}
		z.Online++
		z.CPU += c.CPU
		z.CPUs += c.CPUs
		z.Memory += c.Memory
		z.BusyMB += c.BusyMB
		z.WarmMB += c.WarmMB
		z.FreeMB += c.FreeMB
		z.AvailableMB += c.AvailableMB
		if c.HostTotal > 0 {
			z.HostMemory++
			z.HostUsed += c.HostUsed
			z.HostTotal += c.HostTotal
		}
		z.MemoryTotal += c.MemoryTotal
		z.Busy += c.Busy
		z.Warm += c.Warm
		z.Queue += c.Queue
		z.Flight += c.Flight
		if c.Usage != nil {
			busy += *c.Usage * float64(c.Cores)
			z.Cores += c.Cores
			z.Measured++
		}
		if r := c.Rates; r != nil {
			z.Reporting++
			if z.Rates == nil {
				z.Rates = new(model.Rates)
			}
			z.Rates.Delta.Add(r.Delta)
			z.Rates.Executions += r.Executions
			z.Rates.Errors += r.Errors
			z.Rates.Cold += r.Cold
			z.Rates.Warm += r.Warm
			z.Rates.Drops += r.Drops
			z.Rates.Offloads += r.Offloads
			z.Rates.Violations += r.Violations
			z.Rates.Evaluated += r.Evaluated
		}
	}
	if z.Cores > 0 {
		v := busy / float64(z.Cores)
		z.Usage = &v
	}
	switch {
	case z.Online > 0 && z.Online == z.Workers:
		z.Status = "complete"
	case z.Online > 0:
		z.Status = "partial"
	case z.Stale > 0:
		z.Status = "stale"
	default:
		z.Status = "unavailable"
	}
	return z
}
