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

// Each worker owns a separate set of Prometheus collectors.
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

// Return the collectors owned by this worker for registration with Prometheus.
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

// RecordExecution counts every local completion. Only a successful timed
// execution with a positive function target contributes to SLO compliance.
func (s *Store) RecordExecution(e Execution) {
	outcome := noSLO
	if e.Success && e.Timing.Response > 0 && e.SLOTargetS > 0 {
		if e.Timing.Response.Seconds() <= e.SLOTargetS {
			outcome = sloMet
		} else {
			outcome = sloViolated
		}
	}
	s.registry.recordExecution(e, outcome)
	s.history.add(Invocation{Function: e.Function, Async: e.Async, Warm: e.Warm, Failed: !e.Success, Elapsed: e.Timing.Response, SLOEvaluated: outcome != noSLO, SLOMet: outcome == sloMet})
	if !e.Success || !s.details.Load() {
		return
	}
	labels := prometheus.Labels{"function": e.Function, "area": e.Area}
	s.series.metricCompletions.With(labels).Inc()
	if !e.Warm {
		s.series.metricColdStarts.With(labels).Inc()
	}
	function := prometheus.Labels{"function": e.Function}
	s.series.metricExecutionTime.With(function).Observe(e.Duration)
	if !e.Warm {
		s.series.metricInitializationTime.With(function).Observe(e.InitTime)
	}
	s.series.metricOutputSize.With(function).Observe(float64(e.OutputBytes))
}

// EnableDetails follows the optional per-function metrics configuration.
func (s *Store) EnableDetails(enabled bool) { s.details.Store(enabled) }

// Count a workflow transition when detailed metrics are enabled.
func (s *Store) RecordBranch(task, next string) {
	if s.details.Load() {
		s.series.metricBranchCount.With(prometheus.Labels{"task": task, "next_task": next}).Inc()
	}
}
