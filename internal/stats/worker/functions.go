package worker

import (
	"container/list"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// A generation starts when a name enters the registry, including after eviction.
type Workload struct {
	Accepted, AcceptedCold                                                                     uint64
	Submissions, Successes, Failures, WarmStarts, ColdStarts, Drops, Offloads, OffloadFailures uint64
}

type functionEntry struct {
	profile    profileWindow
	entry      *list.Element
	generation uint64
	workload   Workload
	containers containerSeries
	local      map[TimingKey]*localWindow
	forwarded  map[ForwardingKey]*window.Ring[time.Duration]
}

type functionRegistry struct {
	destinations          map[string]uint64
	executions            Executions
	mu                    sync.Mutex
	size, limit, lifeSize int
	generation            uint64
	functions             map[string]*functionEntry
	recent                list.List
	containers            containerSeries
}

// Only writes refresh recency. All observations for a name leave together.
func (t *functionRegistry) touch(name string) *functionEntry {
	if f := t.functions[name]; f != nil {
		t.recent.MoveToFront(f.entry)
		return f
	}
	if len(t.functions) == t.limit {
		delete(t.functions, t.recent.Remove(t.recent.Back()).(string))
	}
	t.generation++
	f := &functionEntry{entry: t.recent.PushFront(name), generation: t.generation}
	t.functions[name] = f
	return f
}

// Commit the process totals and the function outcome under one lock.
// A reader cannot see a completion without its corresponding start type.
func (t *functionRegistry) recordExecution(e Execution, outcome sloOutcome) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e.Success {
		t.executions.InvocationsOK++
	} else {
		t.executions.InvocationsFail++
	}
	if e.Warm {
		t.executions.WarmStarts++
	} else {
		t.executions.ColdStarts++
	}
	switch outcome {
	case sloMet:
		t.executions.SLOMet++
	case sloViolated:
		t.executions.SLOViolated++
	}
	f := t.touch(e.Function)
	if e.Profile != nil {
		f.profile.record(e, t.size)
	}
	if e.Warm {
		f.workload.WarmStarts++
	} else {
		f.workload.ColdStarts++
	}
	if !e.Success {
		f.workload.Failures++
		return
	}
	f.workload.Successes++
	if e.Timing.Response <= 0 {
		return
	}
	key := TimingKey{Function: e.Function, Async: e.Async, Warm: e.Warm}
	if f.local == nil {
		f.local = make(map[TimingKey]*localWindow)
	}
	w := f.local[key]
	if w == nil {
		w = &localWindow{}
		f.local[key] = w
	}
	w.samples.Add(e.Timing, t.size)
	w.execution.Observe(e.Timing.Execution)
	w.outcomes.Add(outcome, t.size)
}

type FunctionStats struct {
	Profile    ProfileStats
	Name       string
	Generation uint64
	Workload   Workload
	Containers ContainerStats
}

type RegistrySnapshot struct {
	Destinations                                       map[string]uint64
	Functions                                          []FunctionStats
	Containers                                         ContainerStats
	Local                                              map[TimingKey]LocalTimingStats
	Forwarded                                          map[ForwardingKey]window.DurationStats
	WindowSize, LifecycleWindowSize, ProfileWindowSize int
}

// Copy a single function at a time. Sorting and aggregation never hold the
// registry lock, and counters and timings always refer to the same generation.
func (s *Store) RegistrySnapshot() RegistrySnapshot {
	t := &s.registry
	t.mu.Lock()
	names := make([]string, 0, len(t.functions))
	for name := range t.functions {
		names = append(names, name)
	}
	global := t.containers.clone()
	destinations := maps.Clone(t.destinations)
	t.mu.Unlock()
	slices.Sort(names)
	out := RegistrySnapshot{
		Destinations:        destinations,
		WindowSize:          t.size,
		ProfileWindowSize:   min(t.size, maxProfileSamples),
		LifecycleWindowSize: t.lifeSize,
		Containers:          global.stats(),
		Functions:           make([]FunctionStats, 0, len(names)),
		Local:               make(map[TimingKey]LocalTimingStats),
		Forwarded:           make(map[ForwardingKey]window.DurationStats),
	}
	for _, name := range names {
		t.mu.Lock()
		f := t.functions[name]
		if f == nil {
			t.mu.Unlock()
			continue
		}
		v := FunctionStats{Name: name, Generation: f.generation, Workload: f.workload}
		life := f.containers.clone()
		profile := f.profile
		profile.samples = profile.samples.Clone()
		var locals [4]struct {
			execution window.DurationStats
			key       TimingKey
			samples   []LocalTiming
			outcomes  []sloOutcome
		}
		var remote [2]struct {
			key     ForwardingKey
			samples []time.Duration
		}
		i := 0
		for k, w := range f.local {
			locals[i].key = k
			locals[i].execution = w.execution
			locals[i].samples = slices.Clone(w.samples.Values())
			locals[i].outcomes = slices.Clone(w.outcomes.Values())
			i++
		}
		i = 0
		for k, w := range f.forwarded {
			remote[i].key = k
			remote[i].samples = slices.Clone(w.Values())
			i++
		}
		t.mu.Unlock()
		v.Containers = life.stats()
		v.Profile = profile.stats()
		out.Functions = append(out.Functions, v)
		for _, w := range locals {
			if w.samples != nil {
				stats := summarize(w.samples, w.outcomes)
				stats.CumulativeExecution = w.execution
				out.Local[w.key] = stats
			}
		}
		for _, w := range remote {
			if w.samples != nil {
				out.Forwarded[w.key] = durations(w.samples)
			}
		}
	}
	return out
}

// Dashboard reads only the most recently active workloads and global lifecycle.
func (s *Store) RecentWorkloads(limit int) (ContainerStats, []FunctionStats) {
	t := &s.registry
	t.mu.Lock()
	global := t.containers.clone()
	var recent []FunctionStats
	for el := t.recent.Front(); el != nil && len(recent) < limit; el = el.Next() {
		name := el.Value.(string)
		f := t.functions[name]
		recent = append(recent, FunctionStats{Name: name, Generation: f.generation, Workload: f.workload, Profile: f.profile.stats()})
	}
	t.mu.Unlock()
	return global.stats(), recent
}
