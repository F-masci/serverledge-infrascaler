package worker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/serverledge-faas/serverledge/internal/profiling"
)

var durationBuckets = prometheus.ExponentialBuckets(0.01, 2, 15)

const (
	COMPLETIONS         = "completed_count"
	COLD_STARTS         = "cold_starts_count"
	EXECUTION_TIME      = "execution_time"
	INITIALIZATION_TIME = "init_time"
	OUTPUT_SIZE         = "output_size"
	BRANCH_COUNT        = "branch_count"
)

// Each Store owns its collectors so tests and independent registries stay isolated.
type series struct {
	metricCompletions        *prometheus.CounterVec
	metricColdStarts         *prometheus.CounterVec
	metricExecutionTime      *prometheus.HistogramVec
	metricInitializationTime *prometheus.HistogramVec
	metricOutputSize         *prometheus.HistogramVec
	metricBranchCount        *prometheus.CounterVec
}

func newSeries() *series {
	s := &series{}

	s.metricCompletions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: COMPLETIONS,
		Help: "Number of completed function invocations per area",
	}, []string{"area", "function"})
	s.metricColdStarts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: COLD_STARTS,
		Help: "Number of cold starts per function and area",
	}, []string{"area", "function"})
	s.metricExecutionTime = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    EXECUTION_TIME,
		Help:    "Function duration",
		Buckets: durationBuckets,
	}, []string{"function"})
	s.metricInitializationTime = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: INITIALIZATION_TIME,
		Help: "Function initialization time (cold start duration)",
	}, []string{"function"})
	s.metricOutputSize = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: OUTPUT_SIZE,
		Help: "Function output size",
	}, []string{"function"})
	s.metricBranchCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: BRANCH_COUNT,
		Help: "Number of executions of a task among multiple alternatives",
	}, []string{"task", "next_task"})

	return s
}

func (s *Store) Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		s.series.metricCompletions, s.series.metricColdStarts,
		s.series.metricExecutionTime, s.series.metricInitializationTime,
		s.series.metricOutputSize, s.series.metricBranchCount,
	}
}

// Execution describes a completed local attempt. Failed attempts count toward
// runtime totals. Only successful executions contribute to function histograms.
type Execution struct {
	Profile              *profiling.InvocationResourceProfile
	ConfiguredCPUs       float64
	Area, Function       string
	Warm, Success, Async bool
	Timing               LocalTiming
	SLOTargetS           float64
	Duration, InitTime   float64
	OutputBytes          int
}

func (s *Store) RecordExecution(e Execution) {
	s.recordInvocation(e.Warm, e.Success)
	outcome := noSLO
	if e.Success && e.Timing.Response > 0 && e.SLOTargetS > 0 {
		if e.Timing.Response.Seconds() <= e.SLOTargetS {
			outcome = sloMet
			s.sloMet.Add(1)
		} else {
			outcome = sloViolated
			s.sloViolated.Add(1)
		}
	}
	s.registry.recordExecution(e, outcome)
	s.history.add(Invocation{Function: e.Function, Async: e.Async, Warm: e.Warm, Failed: !e.Success, Elapsed: e.Timing.Response, SLOEvaluated: outcome != noSLO, SLOMet: outcome == sloMet})
	if !e.Success {
		return
	}
	if !s.details.Load() {
		return
	}
	s.addCompletedInvocation(e.Area, e.Function, !e.Warm)
	s.addFunctionDurationValue(e.Function, e.Duration)
	if !e.Warm {
		s.addFunctionInitTimeValue(e.Function, e.InitTime)
	}
	s.addFunctionOutputSizeValue(e.Function, float64(e.OutputBytes))
}

// EnableDetails follows the optional per-function metrics configuration.
func (s *Store) EnableDetails(enabled bool) { s.details.Store(enabled) }

func (s *Store) RecordBranch(task, next string) {
	if s.details.Load() {
		s.series.metricBranchCount.With(prometheus.Labels{"task": task, "next_task": next}).Inc()
	}
}

func (s *Store) addCompletedInvocation(area, funcName string, coldStart bool) {
	s.series.metricCompletions.With(prometheus.Labels{"function": funcName, "area": area}).Inc()
	if coldStart {
		s.series.metricColdStarts.With(prometheus.Labels{"function": funcName, "area": area}).Inc()
	}
}
func (s *Store) addFunctionDurationValue(funcName string, duration float64) {
	s.series.metricExecutionTime.With(prometheus.Labels{"function": funcName}).Observe(duration)
}
func (s *Store) addFunctionInitTimeValue(funcName string, initTime float64) {
	s.series.metricInitializationTime.With(prometheus.Labels{"function": funcName}).Observe(initTime)
}
func (s *Store) addFunctionOutputSizeValue(funcName string, size float64) {
	s.series.metricOutputSize.With(prometheus.Labels{"function": funcName}).Observe(size)
}
