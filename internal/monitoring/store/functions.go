package store

import (
	"sort"
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// List functions still exposed by at least one online worker.
func (s *Store) Functions() []model.Function {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.functions()
}

// Group matching names across workers, keeping each worker generation independent.
func (s *Store) functions() []model.Function {
	totals := map[string]model.Function{}
	for _, m := range s.entries {
		if m.State != "online" || m.last == nil || m.last.Worker == nil {
			continue
		}
		for _, row := range m.last.Worker.Functions {
			name := row.Function
			rate := m.functions[name]
			f := totals[name]
			f.Name = name
			addSource(&f, rate, m.last.WithTiming[name])
			totals[name] = f
		}
	}
	rows := make([]model.Function, 0, len(totals))
	for _, f := range totals {
		rows = append(rows, f)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	return rows
}

// Count observed workers separately from those with timings or a valid rate.
func addSource(f *model.Function, rate *float64, timing bool) {
	f.Workers++
	if timing {
		f.Timing++
	}
	if rate != nil {
		f.Reporting++
		if f.Executions == nil {
			f.Executions = new(float64)
		}
		*f.Executions += *rate
	}
}

type series struct {
	last, at time.Time
	points   window.Ring[model.FunctionPoint]
}

// Retain quiet series across gaps. Only positive local completion rates
// can claim a slot, so a long tail of idle functions cannot churn the cache.
func (s *Store) recordFunctions(now time.Time) {
	for name, w := range s.series {
		if now.Sub(w.last) >= s.interval*time.Duration(s.limit) {
			delete(s.series, name)
		}
	}
	rows := s.functions()
	for _, f := range rows {
		if w := s.series[f.Name]; w != nil && f.Executions != nil && *f.Executions > 0 {
			w.last = now
		}
	}
	allActive := false
	for _, f := range rows {
		w := s.series[f.Name]
		if w == nil {
			active := f.Executions != nil && *f.Executions > 0
			if !active {
				continue
			}
			if len(s.series) >= s.FunctionLimit {
				if allActive {
					continue
				}
				oldest := now
				var victim string
				for name, c := range s.series {
					if c.last.Before(oldest) || c.last.Equal(oldest) && name < victim {
						oldest, victim = c.last, name
					}
				}
				if victim == "" {
					allActive = true
					continue
				}
				delete(s.series, victim)
			}
			w = &series{last: now}
			s.series[f.Name] = w
		}
		w.at = now
		w.points.Add(model.FunctionPoint{At: now, Workers: f.Workers, Reporting: f.Reporting, Executions: f.Executions}, s.limit)
	}
	for _, w := range s.series {
		if !w.at.Equal(now) {
			w.points.Add(model.FunctionPoint{At: now}, s.limit)
		}
	}
}

type FunctionSource struct {
	ID         string   `json:"id"`
	Ring       string   `json:"ring"`
	Executions *float64 `json:"executions"`
	Timing     bool     `json:"with_timing"`
}
type FunctionDetail struct {
	model.Function
	Sources []FunctionSource      `json:"sources"`
	History []model.FunctionPoint `json:"history"`
}

// Only the selected function needs a breakdown. Read its sources and history
// at the same revision without materializing the full zone function list.
func (s *Store) Function(name string) FunctionDetail {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d := FunctionDetail{Function: model.Function{Name: name}}
	for _, m := range s.entries {
		if m.State != "online" || m.last == nil || m.last.Worker == nil {
			continue
		}
		rate, ok := m.functions[name]
		if !ok && m.functions == nil {
			// A round with no poll preserves the inventory but has no valid rates.
			for i := range m.last.Worker.Functions {
				if m.last.Worker.Functions[i].Function == name {
					ok = true
					break
				}
			}
		}
		if !ok {
			continue
		}
		timing := m.last.WithTiming[name]
		addSource(&d.Function, rate, timing)
		d.Sources = append(d.Sources, FunctionSource{ID: m.ID, Ring: m.Ring, Executions: rate, Timing: timing})
	}
	if w := s.series[name]; w != nil {
		d.History = w.points.Ordered()
	}
	return d
}
