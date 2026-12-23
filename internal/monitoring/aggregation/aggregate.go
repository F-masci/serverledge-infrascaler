// Package aggregation separates LB ingress from local worker executions.
package aggregation

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	worker "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

func Measure(prev, cur *model.Sample) (model.Point, map[string]*float64) {
	p := model.Point{At: cur.At}
	var dt float64
	if prev != nil && prev.Instance == cur.Instance {
		dt = cur.At.Sub(prev.At).Seconds()
	}
	s := cur.Worker
	if s == nil {
		if dt > 0 && cur.Ingress >= prev.Ingress {
			rate := float64(cur.Ingress-prev.Ingress) / dt
			p.Ingress = &rate
			if cur.LocalRejected >= prev.LocalRejected && cur.UpstreamRejected >= prev.UpstreamRejected {
				local := float64(cur.LocalRejected-prev.LocalRejected) / dt
				upstream := float64(cur.UpstreamRejected-prev.UpstreamRejected) / dt
				total := local + upstream
				p.LocalRejected, p.UpstreamRejected, p.Rejected = &local, &upstream, &total
			}
			if cur.LBErrors >= prev.LBErrors {
				v := float64(cur.LBErrors-prev.LBErrors) / dt
				p.LBErrors = &v
			}
		}
		return p, nil
	}
	p.Metrics = model.Metrics{
		CPU:    s.UsedCPUs,
		CPUs:   s.TotalCPUs,
		Memory: s.BusyMemMB + s.WarmMemMB,
		BusyMB: s.BusyMemMB, WarmMB: s.WarmMemMB,
		FreeMB:      s.TotalMemMB - s.BusyMemMB - s.WarmMemMB,
		AvailableMB: s.TotalMemMB - s.BusyMemMB,
		MemoryTotal: s.TotalMemMB,
		Busy:        s.BusyContainers,
		Warm:        s.WarmContainers,
		Queue:       s.QueueLength,
		Flight:      s.InFlight,
		Draining:    s.Draining,
	}
	if u := s.ResourceUsage; u != nil && !u.Stale && u.CPU != nil && u.CPU.Cores > 0 {
		p.Usage = &u.CPU.Busy
		p.Cores = u.CPU.Cores
	}
	if u := s.ResourceUsage; u != nil && !u.Stale && u.Memory != nil {
		p.HostUsed = u.Memory.Used
		p.HostTotal = u.Memory.Total
	}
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
	if dt <= 0 || prev.Worker == nil {
		return p, functions
	}
	a := prev.Worker
	valid := s.LocalDecisions >= a.LocalDecisions
	rate := func(n, b int64) float64 {
		if n < b {
			valid = false
			return 0
		}
		return float64(n-b) / dt
	}
	r := model.Rates{
		Errors:     rate(s.InvocationsFail, a.InvocationsFail),
		Cold:       rate(s.ColdStarts, a.ColdStarts),
		Warm:       rate(s.WarmStarts, a.WarmStarts),
		Drops:      rate(s.Drops, a.Drops),
		Offloads:   rate(s.Offloads, a.Offloads),
		Violations: rate(s.SLOViolated, a.SLOViolated),
		Evaluated:  rate(s.SLOEvaluated, a.SLOEvaluated),
	}
	r.Executions = rate(s.InvocationsOK, a.InvocationsOK) + r.Errors
	if valid {
		r.Delta = model.Counts{
			Decisions:  (s.LocalDecisions - a.LocalDecisions) + (s.Offloads - a.Offloads) + (s.Drops - a.Drops),
			Executions: s.InvocationsOK - a.InvocationsOK + (s.InvocationsFail - a.InvocationsFail),
			Errors:     s.InvocationsFail - a.InvocationsFail,
			Drops:      s.Drops - a.Drops,
			Cold:       s.ColdStarts - a.ColdStarts,
			Warm:       s.WarmStarts - a.WarmStarts,
			Evaluated:  s.SLOEvaluated - a.SLOEvaluated,
			Violations: s.SLOViolated - a.SLOViolated,
		}
		p.Rates = &r
	}
	return p, functions
}

func addRate(total **float64, rate *float64) {
	if rate == nil {
		return
	}
	if *total == nil {
		*total = new(float64)
	}
	**total += *rate
}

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
