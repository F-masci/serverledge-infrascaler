// Package worker owns worker telemetry. Scheduling and resource ownership stay in node.
package worker

import (
	"sort"
	"sync/atomic"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// Store collects process-wide events. Create an isolated instance with NewStore.
type Store struct {
	usage                                       atomic.Pointer[ResourceUsage]
	history                                     invocationHistory
	registry                                    functionRegistry
	series                                      *series
	details                                     atomic.Bool
	httpReceived, httpAdmitted, drainRejections atomic.Int64
	syncSubmissions, asyncSubmissions           atomic.Int64
	invocationsOK                               atomic.Int64
	invocationsFail                             atomic.Int64
	warmStarts                                  atomic.Int64
	coldStarts                                  atomic.Int64
	scheduler                                   schedulerCounters
	sloMet, sloViolated                         atomic.Int64
}

var Default = NewStore()

const (
	DefaultWindowSize   = window.DefaultSize
	DefaultMaxFunctions = 64
)

func NewStore() *Store {
	return NewStoreWithWindows(DefaultWindowSize, DefaultMaxFunctions)
}

func NewStoreWithWindows(size, maxFunctions int) *Store {
	if size <= 0 || maxFunctions <= 0 {
		panic("timing window size and function limit must be positive")
	}
	// Four compact local windows save 28 bytes per configured slot.
	// Lifecycle samples use 56 bytes every four slots, including a separate
	// global window that survives function eviction.
	return &Store{series: newSeries(), registry: functionRegistry{
		size:      size,
		limit:     maxFunctions,
		lifeSize:  max(1, size/4),
		functions: make(map[string]*functionEntry),
	}}
}

// RecordHTTPAdmission counts /invoke attempts before function and payload validation.
func (s *Store) RecordHTTPAdmission(admitted bool) {
	s.httpReceived.Add(1)
	if admitted {
		s.httpAdmitted.Add(1)
	} else {
		s.drainRejections.Add(1)
	}
}

// RecordSubmission counts scheduler entries, including internal workflow tasks.
func (s *Store) RecordSubmission(function string, async bool) {
	s.registry.mu.Lock()
	s.registry.touch(function).workload.Submissions++
	s.registry.mu.Unlock()
	if async {
		s.asyncSubmissions.Add(1)
	} else {
		s.syncSubmissions.Add(1)
	}
}

// recordInvocation updates live invocation and warm/cold start counters.
func (s *Store) recordInvocation(warm bool, succeeded bool) {
	if succeeded {
		s.invocationsOK.Add(1)
	} else {
		s.invocationsFail.Add(1)
	}
	if warm {
		s.warmStarts.Add(1)
	} else {
		s.coldStarts.Add(1)
	}
}

// PoolSummary holds live busy/warm container counts for a single function pool.
type PoolSummary struct {
	Function   string
	Busy, Warm int
}

type Admission struct {
	HTTPReceived, HTTPAdmitted, DrainRejections int64
	Draining                                    bool
	InFlight                                    int64
}

type Executions struct {
	SLOMet, SLOViolated            int64
	InvocationsOK, InvocationsFail int64
	WarmStarts, ColdStarts         int64
}

type Containers struct {
	BusyContainers, WarmContainers int
	Pools                          []PoolSummary
}

// RuntimeStats is a thread-safe live snapshot of the worker node's resources, pools, and counters.
type RuntimeStats struct {
	Admission  Admission
	Scheduling Scheduling
	Executions Executions
	Resources  Resources
	Containers Containers
}

// Resources is a point-in-time view of scheduler allocations.
type Resources struct {
	TotalCPUs, UsedCPUs              float64
	TotalMemMB, BusyMemMB, WarmMemMB int64
}

func (r Resources) AvailableMemory() int64 { return r.TotalMemMB - r.BusyMemMB }
func (r Resources) FreeMemory() int64      { return r.AvailableMemory() - r.WarmMemMB }
func (r Resources) AvailableCPUs() float64 { return r.TotalCPUs - r.UsedCPUs }

func (s *Store) Admission(draining bool, active int64) Admission {
	return Admission{
		HTTPReceived: s.httpReceived.Load(), HTTPAdmitted: s.httpAdmitted.Load(),
		DrainRejections: s.drainRejections.Load(), Draining: draining, InFlight: active,
	}
}

func (s *Store) Executions() Executions {
	return Executions{
		SLOMet: s.sloMet.Load(), SLOViolated: s.sloViolated.Load(),
		InvocationsOK: s.invocationsOK.Load(), InvocationsFail: s.invocationsFail.Load(),
		WarmStarts: s.warmStarts.Load(), ColdStarts: s.coldStarts.Load(),
	}
}

// Snapshot takes ownership of a detached pool list.
func (s *Store) Snapshot(r Resources, pools []PoolSummary, draining bool, inFlight int64) RuntimeStats {
	busyTotal, warmTotal := 0, 0
	active := pools[:0]
	for _, p := range pools {
		busyTotal += p.Busy
		warmTotal += p.Warm
		if p.Busy+p.Warm > 0 {
			active = append(active, p)
		}
	}
	pools = active
	sort.Slice(pools, func(i, j int) bool { return pools[i].Function < pools[j].Function })

	return RuntimeStats{
		Admission:  s.Admission(draining, inFlight),
		Scheduling: s.Scheduling(),
		Executions: s.Executions(),
		Resources:  r,
		Containers: Containers{BusyContainers: busyTotal, WarmContainers: warmTotal, Pools: pools},
	}
}
