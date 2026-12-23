// Package store retains one complete sample per member and bounded numeric histories.
package store

import (
	"encoding/json"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/monitoring/aggregation"
	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

type member struct {
	model.Component
	last      *model.Sample
	pending   *model.Sample
	attempt   time.Time
	failure   string
	functions map[string]*float64
	history   window.Ring[model.Point]
}

type Store struct {
	instance        string
	round           model.Round
	mu              sync.RWMutex
	area            string
	interval, stale time.Duration
	limit           int
	healthy         bool
	entries         map[string]*member
	history         window.Ring[model.Point]
	events          window.Ring[model.Event]
	series          map[string]*series
	FunctionLimit   int
	published       time.Time
	quality         window.Ring[qualityBucket]
	revision        uint64
	changed         chan struct{}
}

func New(area string, interval, stale time.Duration, limit int) *Store {
	return &Store{instance: shortuuid.New(), area: area, interval: interval, stale: stale, limit: limit,
		FunctionLimit: 128, series: make(map[string]*series),
		entries: make(map[string]*member), changed: make(chan struct{}),
	}
}

func (s *Store) notify() {
	s.revision++
	close(s.changed)
	s.changed = make(chan struct{})
}

// Changes coalesces updates for slow clients. Subscribers hold no queue in the store.
func (s *Store) Changes() (uint64, <-chan struct{}) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.revision, s.changed
}

func (s *Store) event(now time.Time, key, state string) {
	s.events.Add(model.Event{Time: now, Key: key, State: state}, 500)
}

func (s *Store) Reconcile(targets []model.Target, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	if s.healthy != ok {
		s.healthy = ok
		s.notify()
	}
	if !ok {
		return
	}
	found := make(map[string]bool, len(targets))
	for _, t := range targets {
		k := t.Key()
		found[k] = true
		if old := s.entries[k]; old != nil && old.Target == t {
			continue
		}
		state := "discovered"
		if t.URL == "" {
			state = "unsupported"
		}
		s.entries[k] = &member{Component: model.Component{Target: t, State: state, Discovered: now}}
		s.event(now, k, state)
		s.notify()
	}
	for k := range s.entries {
		if !found[k] {
			delete(s.entries, k)
			s.event(now, k, "removed")
			s.notify()
		}
	}
}

func (s *Store) Targets() []model.Target {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Target, 0, len(s.entries))
	for _, m := range s.entries {
		if m.URL != "" {
			out = append(out, m.Target)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

// Apply stages the latest poll. The dashboard reads only committed revisions.
// If two polls finish in one tick, the next delta spans both samples.
func (s *Store) Apply(t model.Target, at time.Time, sample *model.Sample, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.entries[t.Key()]
	if m == nil || m.Target != t || at.Before(m.Discovered) || at.Before(m.attempt) || (m.Attempt != nil && !at.After(*m.Attempt)) {
		return
	}
	m.pending, m.attempt, m.failure = sample, at, reason
}

func (s *Store) commit(m *member) {
	sample, at, reason := m.pending, m.attempt, m.failure
	m.pending = nil
	m.attempt = time.Time{}
	m.Span = 0
	m.LocalRejected, m.UpstreamRejected = nil, nil
	m.Rates, m.Ingress, m.Rejected, m.LBErrors = nil, nil, nil, nil
	m.functions = nil
	if at.IsZero() {
		return
	}
	t := m.Target
	before := m.State
	m.Attempt = &at
	m.LastError = reason
	if sample == nil {
		m.Failure = &at
		m.Failures++
		switch {
		case reason == "unsupported":
			m.State = "unsupported"
		case m.Failures >= 3:
			m.State = "unreachable"
		case m.Success == nil:
			m.State = "discovered"
		default:
			m.State = "stale"
		}
	} else {
		if m.Instance != "" && m.Instance != sample.Instance {
			s.event(at, t.Key(), "restarted")
		}
		received := sample.Received
		if received.IsZero() {
			received = at
		}
		prev := m.last
		if prev != nil {
			gap := sample.At.Sub(prev.At)
			if gap <= 0 || gap > 3*s.interval || sample.Instance != prev.Instance || received.Sub(*m.Success) > 3*s.interval {
				prev = nil
			} else {
				m.Span = gap.Seconds()
			}
		}
		m.Point, m.functions = aggregation.Measure(prev, sample)
		if t.Kind != model.LB {
			m.Ingress, m.Rejected, m.LBErrors = nil, nil, nil
			m.LocalRejected, m.UpstreamRejected = nil, nil
		}
		m.last = sample
		m.Success = &received
		m.Instance = sample.Instance
		m.State = "online"
		m.Failures = 0
	}
	if m.State != before {
		s.event(at, t.Key(), m.State)
	}
}

func (s *Store) components() []model.Component {
	list := make([]model.Component, 0, len(s.entries))
	for _, m := range s.entries {
		list = append(list, m.Component)
	}
	return list
}

// Publish commits one completed collection round, independent of HTTP clients.
func (s *Store) Publish(now time.Time, round model.Round) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !now.After(s.published) {
		return
	}
	previous := s.published
	s.round = round
	s.published = now
	for k, m := range s.entries {
		s.commit(m)
		if m.State == "online" && now.Sub(*m.Success) > s.stale {
			m.State = "stale"
			s.event(now, k, m.State)
		}
		p := m.Point
		if m.State != "online" {
			p = model.Point{}
		}
		p.At = now
		m.history.Add(p, s.limit)
	}
	z := aggregation.Zone(now, s.components())
	coverage := z.Coverage
	z.Point.Sources = &coverage
	s.history.Add(z.Point, s.limit)
	bucket := qualityBucket{at: now, partial: z.Reporting < z.Workers}
	if z.Rates != nil {
		bucket.counts = z.Rates.Delta
		bucket.start = previous
	}
	s.quality.Add(bucket, int(time.Minute/s.interval)+1)
	s.recordFunctions(now)
	s.notify()
}

func (s *Store) View() model.View {
	s.mu.RLock()
	at := s.published
	if at.IsZero() {
		at = time.Now().UTC()
	}
	quality := s.recentQuality(at)
	v := model.View{Instance: s.instance, Round: s.round,
		Retention:   s.interval.Seconds() * float64(s.limit),
		Area:        s.area,
		Revision:    s.revision,
		DiscoveryOK: s.healthy,
		Interval:    s.interval.Seconds(),
		Components:  s.components(),
		History:     s.history.Ordered(),
		Events:      s.events.Ordered(),
	}
	s.mu.RUnlock()
	sort.Slice(v.Components, func(i, j int) bool { return v.Components[i].Key() < v.Components[j].Key() })
	slices.Reverse(v.Events)
	v.Zone = aggregation.Zone(at, v.Components)
	v.Zone.Quality = quality
	return v
}

type Detail struct {
	Instance  string          `json:"instance_id"`
	Revision  uint64          `json:"revision"`
	Component model.Component `json:"component"`
	Snapshot  json.RawMessage `json:"snapshot"`
	History   []model.Point   `json:"history"`
}

func (s *Store) Detail(key string) (Detail, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.entries[key]
	if m == nil {
		return Detail{}, false
	}
	d := Detail{Instance: s.instance, Revision: s.revision, Component: m.Component, History: m.history.Ordered()}
	if m.last != nil {
		d.Snapshot = m.last.Body
	}
	return d, true
}
