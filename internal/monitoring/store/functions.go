package store

import (
	"sort"
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

func (s *Store) Functions() []model.Function {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.functions()
}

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
			f.Workers++
			if m.last.WithTiming[name] {
				f.Timing++
			}
			if rate != nil {
				f.Reporting++
				if f.Executions == nil {
					f.Executions = new(float64)
				}
				*f.Executions += *rate
			}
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

type series struct {
	last, at time.Time
	points   window.Ring[model.FunctionPoint]
}

// Retain quiet series across gaps. Only new observations or executions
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
			if !active && f.Executions != nil {
				continue
			}
			if len(s.series) >= s.FunctionLimit {
				if !active || allActive {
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
func (s *Store) FunctionHistory(name string) []model.FunctionPoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if w := s.series[name]; w != nil {
		return w.points.Ordered()
	}
	return nil
}
