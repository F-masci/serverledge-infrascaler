package lb

import (
	"container/list"
	"maps"
	"strings"
	"sync"
	"time"
)

const (
	MaxFunctions = 64
	MaxRoutes    = 256
	HistorySize  = 5
)

// Registry is scoped to one balancer. Its lock protects bookkeeping only.
// No registry method calls routing, the proxy, or the IC tracker.
type Registry struct {
	mu                sync.Mutex
	rings             map[string]*Ring
	targets           map[string]*Target
	functions         map[string]*functionEntry
	recent            list.List
	generation        uint64
	history           history
	routes            map[Route]uint64
	overflow, skipped uint64
}

type Outcomes struct {
	Forwarded, InFlight, Completed, Rejected, Errors, Cancelled uint64
	Warm, Cold, Async                                           uint64
}

type Series struct {
	Outcomes
	syncTimes, asyncTimes *TimingWindow
}

// Each populated mode owns a separate timing window. Snapshots sort after
// releasing the registry lock. Idle rings and unused modes allocate no samples.
func (s Series) Timings() (syncStats, asyncStats TimingStats) {
	if s.syncTimes != nil {
		syncStats = s.syncTimes.Snapshot()
	}
	if s.asyncTimes != nil {
		asyncStats = s.asyncTimes.Snapshot()
	}
	return
}

type Ring struct {
	Series
	Selected, Pending, FallbackIn, FallbackOut, LocalRejected uint64
}
type Target struct {
	Generation  uint64
	ResponseSum time.Duration
	Outcomes
	LastForwarded time.Time
}
type Route struct{ Selected, Forwarded string }

func (r *Registry) ring(id string) *Ring {
	if r.rings == nil {
		r.rings = make(map[string]*Ring)
	}
	if r.rings[id] == nil {
		r.rings[id] = new(Ring)
	}
	return r.rings[id]
}

// Removing membership detaches the old counters. Late completions retain
// only the previous target object, even if a replacement reuses its name.
func (r *Registry) RemoveTarget(name string) {
	r.mu.Lock()
	delete(r.targets, name)
	r.mu.Unlock()
}

type Attempt struct {
	registry                          *Registry
	name, selected, forwarded, target string
	generation                        uint64
	worker                            *Target
	slo                               float64
}

func (r *Registry) Begin(name string) Attempt {
	a := Attempt{registry: r}
	r.mu.Lock()
	defer r.mu.Unlock()
	// Unknown function names originate in the URL. Bound retained key bytes too.
	if name == "" || len(name) > 256 {
		r.skipped++
		return a
	}
	f := r.touch(name)
	a.name = f.Name
	a.generation = f.Generation
	f.Received++
	f.Pending++
	return a
}

func (a *Attempt) Select(id string, slo float64) {
	if a == nil || a.registry == nil {
		return
	}
	a.selected, a.slo = id, slo
	r := a.registry
	r.mu.Lock()
	ring := r.ring(id)
	ring.Selected++
	ring.Pending++
	r.mu.Unlock()
}

func (a *Attempt) Forward(ringID, target string, now time.Time) {
	r := a.registry
	if r == nil {
		return
	}
	a.forwarded, a.target = ringID, target
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.targets == nil {
		r.targets = make(map[string]*Target)
	}
	if r.targets[target] == nil {
		r.generation++
		r.targets[target] = &Target{Generation: r.generation}
	}
	a.worker = r.targets[target]
	a.worker.LastForwarded = now
	a.worker.start()
	ring := r.ring(ringID)
	ring.start()
	if a.selected != ringID {
		r.ring(a.selected).FallbackOut++
		ring.FallbackIn++
	}
	r.route(Route{a.selected, ringID})
	if f := a.function(); f != nil {
		f.start()
		if a.selected != ringID {
			f.Fallbacks++
		}
	}
}

func (r *Registry) route(key Route) {
	if r.routes == nil {
		r.routes = make(map[Route]uint64)
	}
	if len(r.routes) >= MaxRoutes && r.routes[key] == 0 {
		r.overflow++
		return
	}
	r.routes[key]++
}

func (o *Outcomes) start() { o.Forwarded++; o.InFlight++ }

type Result string

const (
	Warm      Result = "warm"
	Cold      Result = "cold"
	Async     Result = "async"
	Other     Result = "unclassified"
	Rejected  Result = "rejected"
	Failed    Result = "error"
	Cancelled Result = "cancelled"
)

func (o *Outcomes) finish(result Result, forwarded bool) {
	o.Completed++
	if forwarded {
		o.InFlight--
	}
	switch result {
	case Warm:
		o.Warm++
	case Cold:
		o.Cold++
	case Async:
		o.Async++
	case Rejected:
		o.Rejected++
	case Failed:
		o.Errors++
	case Cancelled:
		o.Cancelled++
	}
}

func (s *Series) record(t Timing, result Result) {
	var dst **TimingWindow
	switch result {
	case Warm, Cold:
		dst = &s.syncTimes
	case Async:
		dst = &s.asyncTimes
	default:
		return
	}
	if *dst == nil {
		*dst = new(TimingWindow)
	}
	(*dst).Record(t)
}

// Finish attributes local failures to the selected ring and upstream outcomes
// to the actual destination. A fallback never counts as two executions.
func (a *Attempt) Finish(t Timing, result Result, status int, now time.Time) {
	r := a.registry
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	sent := a.worker != nil
	if a.selected != "" {
		chosen := r.rings[a.selected]
		chosen.Pending--
		if !sent {
			if result == Rejected {
				chosen.LocalRejected++
			}
			chosen.finish(result, false)
			r.route(Route{Selected: a.selected})
		}
	}
	if sent {
		a.worker.finish(result, true)
		if result == Cold || result == Warm {
			a.worker.ResponseSum += t.Response
		}
		ring := r.rings[a.forwarded]
		ring.finish(result, true)
		ring.record(t, result)
	}
	item := Invocation{Finished: now, Function: a.name, Selected: a.selected, Forwarded: a.forwarded, Target: a.target, Result: result, Status: status, Elapsed: t.Response}
	if a.slo > 0 && (result == Cold || result == Warm) {
		item.SLOEvaluated = true
		item.SLOMet = t.Response.Seconds() <= a.slo
	}
	r.history.add(item)
	if f := a.function(); f != nil {
		f.Pending--
		f.finish(result, sent)
		f.record(t, result)
		if item.SLOEvaluated {
			f.SLOEvaluated++
			if !item.SLOMet {
				f.SLOViolated++
			}
		}
		f.history.add(item)
	}
}

type View struct {
	Rings             map[string]Ring
	Targets           map[string]Target
	Functions         []Function
	Recent            []Invocation
	Routes            map[Route]uint64
	Overflow, Skipped uint64
}

func (r *Registry) Snapshot() View {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := View{Rings: make(map[string]Ring, len(r.rings)), Targets: make(map[string]Target, len(r.targets)), Functions: make([]Function, 0, len(r.functions)), Recent: r.history.snapshot(), Routes: maps.Clone(r.routes), Overflow: r.overflow, Skipped: r.skipped}
	for id, s := range r.rings {
		v.Rings[id] = *s
	}
	for id, s := range r.targets {
		v.Targets[id] = *s
	}
	for e := r.recent.Front(); e != nil; e = e.Next() {
		f := r.functions[e.Value.(string)]
		item := f.Function
		item.Recent = f.history.snapshot()
		v.Functions = append(v.Functions, item)
	}
	return v
}

type Function struct {
	Name                                                                string
	Generation, Received, Pending, Fallbacks, SLOEvaluated, SLOViolated uint64
	Series
	Recent []Invocation
}

type functionEntry struct {
	Function
	entry   *list.Element
	history history
}

func (r *Registry) touch(name string) *functionEntry {
	if f := r.functions[name]; f != nil {
		r.recent.MoveToFront(f.entry)
		return f
	}
	if r.functions == nil {
		r.functions = make(map[string]*functionEntry)
	}
	if len(r.functions) == MaxFunctions {
		delete(r.functions, r.recent.Remove(r.recent.Back()).(string))
	}
	name = strings.Clone(name)
	r.generation++
	f := &functionEntry{Function: Function{Name: name, Generation: r.generation}, entry: r.recent.PushFront(name)}
	r.functions[name] = f
	return f
}

// In-flight requests must neither pin evicted windows nor update a new generation.
func (a *Attempt) function() *functionEntry {
	f := a.registry.functions[a.name]
	if f != nil && f.Generation == a.generation {
		return f
	}
	return nil
}

type Invocation struct {
	Finished                              time.Time
	Function, Selected, Forwarded, Target string
	Result                                Result
	Status                                int
	Elapsed                               time.Duration
	SLOEvaluated, SLOMet                  bool
}

type history struct {
	entries     [HistorySize]Invocation
	next, count int
}

func (h *history) add(i Invocation) {
	h.entries[h.next] = i
	h.next = (h.next + 1) % HistorySize
	h.count = min(HistorySize, h.count+1)
}
func (h *history) snapshot() []Invocation {
	items := make([]Invocation, h.count)
	for i := range items {
		items[i] = h.entries[(h.next+HistorySize-1-i)%HistorySize]
	}
	return items
}
