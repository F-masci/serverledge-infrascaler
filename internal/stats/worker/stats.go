// Package worker owns worker telemetry. Scheduling and resource ownership stay in node.
package worker

import (
	"sort"
	"sync/atomic"

	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

// Store collects events for one worker process.
type Store struct {
	usage                             atomic.Pointer[ResourceUsage]
	history                           invocationHistory
	registry                          functionRegistry
	series                            *series
	details                           atomic.Bool
	httpAdmitted, drainRejections     atomic.Int64
	syncSubmissions, asyncSubmissions atomic.Int64
	scheduler                         schedulerCounters
}

var Default = NewStore()

const (
	DefaultWindowSize   = window.DefaultSize
	DefaultMaxFunctions = 64
)

// Use the default sample window and function limit.
func NewStore() *Store {
	return NewStoreWithWindows(DefaultWindowSize, DefaultMaxFunctions)
}

// Bound per-function samples and retain a shorter history for container lifecycles.
func NewStoreWithWindows(size, maxFunctions int) *Store {
	if size <= 0 || maxFunctions <= 0 {
		panic("timing window size and function limit must be positive")
	}
	// The global lifecycle window survives eviction of a function.
	return &Store{series: newSeries(), registry: functionRegistry{
		size:      size,
		limit:     maxFunctions,
		lifeSize:  max(1, size/4),
		functions: make(map[string]*functionEntry),
	}}
}

// RecordHTTPAdmission counts /invoke attempts before function and payload validation.
func (s *Store) RecordHTTPAdmission(admitted bool) {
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

// Include warm containers whose memory can be reclaimed.
func (r Resources) AvailableMemory() int64 { return r.TotalMemMB - r.BusyMemMB }

// Exclude both running and idle containers.
func (r Resources) FreeMemory() int64 { return r.AvailableMemory() - r.WarmMemMB }

// Report the remaining scheduler budget in cores.
func (r Resources) AvailableCPUs() float64 { return r.TotalCPUs - r.UsedCPUs }

// admission derives the total from the two disjoint admission outcomes.
// InFlight is sampled separately and includes work admitted before validation.
func (s *Store) admission(draining bool, active int64) Admission {
	admitted, rejected := s.httpAdmitted.Load(), s.drainRejections.Load()
	return Admission{HTTPReceived: admitted + rejected, HTTPAdmitted: admitted, DrainRejections: rejected, Draining: draining, InFlight: active}
}

// Executions reads the outcome, start type and SLO of each completion together.
func (s *Store) Executions() Executions {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return s.registry.executions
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
		Admission:  s.admission(draining, inFlight),
		Scheduling: s.scheduling(),
		Executions: s.Executions(),
		Resources:  r,
		Containers: Containers{BusyContainers: busyTotal, WarmContainers: warmTotal, Pools: pools},
	}
}
