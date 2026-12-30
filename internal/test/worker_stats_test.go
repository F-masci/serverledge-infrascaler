package test

import (
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// A successful cold start contributes to both views. A failed one is only
// visible in runtime totals.
func TestConcurrentWorkerStats(t *testing.T) {
	store := worker.NewStore()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(store.Collectors()...)
	store.RecordExecution(worker.Execution{Function: "disabled", Success: true, Warm: true})
	store.EnableDetails(true)
	store.RecordBranch("start", "end")
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			store.RecordHTTPAdmission(i%2 == 0)
			store.RecordSubmission("hello", i%2 == 0)
			store.RecordExecution(worker.Execution{Area: "ROME", Function: "hello", Warm: i%2 == 0, Success: i%4 != 3, Timing: worker.LocalTiming{Response: time.Millisecond}, Duration: 0.25, InitTime: 0.125, OutputBytes: 8})
			store.Snapshot(worker.Resources{}, nil, false, 0)
			store.RegistrySnapshot()
		}(i)
	}
	wg.Wait()
	s := store.Snapshot(worker.Resources{}, nil, false, 0)
	if s.Admission.HTTPReceived != 100 || s.Admission.HTTPAdmitted != 50 || s.Admission.DrainRejections != 50 || s.Scheduling.SyncSubmissions != 50 || s.Scheduling.AsyncSubmissions != 50 ||
		s.Executions.InvocationsOK != 76 || s.Executions.InvocationsFail != 25 || s.Executions.WarmStarts != 51 || s.Executions.ColdStarts != 50 {
		t.Fatalf("unexpected runtime totals: %+v", s)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counters := map[string]float64{"completed_count": 75, "cold_starts_count": 25, "branch_count": 1}
	histograms := map[string]struct {
		count   uint64
		sum     float64
		buckets int
	}{
		"execution_time": {75, 75 * 0.25, 15},
		"init_time":      {25, 25 * 0.125, len(prometheus.DefBuckets)},
		"output_size":    {75, 75 * 8, len(prometheus.DefBuckets)},
	}
	if len(families) != len(counters)+len(histograms) {
		t.Fatalf("unexpected metrics: %v", families)
	}
	for _, f := range families {
		if len(f.Metric) != 1 {
			t.Fatalf("unexpected series: %v", f)
		}
		m := f.Metric[0]
		if want, ok := counters[f.GetName()]; ok {
			if m.GetCounter().GetValue() != want {
				t.Errorf("unexpected counter: %v", f)
			}
		} else {
			want, ok := histograms[f.GetName()]
			h := m.GetHistogram()
			if !ok || h.GetSampleCount() != want.count || h.GetSampleSum() != want.sum || len(h.GetBucket()) != want.buckets {
				t.Errorf("unexpected histogram: %v", f)
			}
		}
	}
}

// Timing aggregates must remain separate even with the Prometheus exporter disabled.
func TestWorkerTimingByFunction(t *testing.T) {
	store := worker.NewStore()
	sample := worker.Execution{Function: "resize", Success: true, Timing: worker.LocalTiming{Response: 10 * time.Millisecond, Queue: time.Millisecond, Dispatch: 2 * time.Millisecond, Preparation: time.Millisecond, Execution: 4 * time.Millisecond, RetryBackoff: time.Millisecond, Overhead: time.Millisecond}}
	store.RecordExecution(sample)
	store.RecordExecution(sample)
	sample.Success = false
	store.RecordExecution(sample)
	sample.Success = true
	sample.Warm = true
	store.RecordExecution(sample)
	sample.Async = true
	store.RecordExecution(sample)
	sample.Function = "hello"
	store.RecordExecution(sample)
	totals := store.RegistrySnapshot().Local
	cold := totals[worker.TimingKey{Function: "resize"}]
	if len(totals) != 4 || cold.Response.Count != 2 || cold.Queue.PositiveCount != 2 || cold.Response.Sum != 20*time.Millisecond || cold.Response.Sum != cold.Queue.Sum+cold.Dispatch.Sum+cold.Preparation.Sum+cold.Execution.Sum+cold.RetryBackoff.Sum+cold.Overhead.Sum {
		t.Fatalf("unexpected local timings: %+v", totals)
	}
	key := worker.ForwardingKey{Function: "resize"}
	store.RecordForwarding(key, time.Second)
	store.RecordForwarding(worker.ForwardingKey{Function: "resize", Async: true}, time.Millisecond)
	remote := store.RegistrySnapshot().Forwarded
	if len(remote) != 2 || remote[key].Sum != time.Second || remote[key].Count != 1 {
		t.Fatalf("unexpected forwarding timings: %+v", remote)
	}
}

func TestTimingWindow(t *testing.T) {
	store := worker.NewStoreWithWindows(3, 2)
	key := worker.ForwardingKey{Function: "a"}
	for _, v := range []time.Duration{100, 4, 7, 3, 5} {
		store.RecordExecution(worker.Execution{Function: "a", Success: true, Timing: worker.LocalTiming{Response: v, Execution: v - 3, Queue: 3}})
		store.RecordForwarding(key, v)
	}
	s := store.RegistrySnapshot().Local[worker.TimingKey{Function: "a"}]
	if s.CumulativeExecution.Count != 5 || s.CumulativeExecution.Sum != 104 {
		t.Fatalf("unexpected cumulative service time: %+v", s.CumulativeExecution)
	}
	if s.Response.Count != 3 || s.Response.Min != 3 || s.Response.Max != 7 || s.Response.Mean() != 5 || s.Execution.Min != 0 || s.Execution.PositiveCount != 2 || s.ResponseQuantiles.P50 != 5 || s.ResponseQuantiles.P99 != 7 || store.RegistrySnapshot().Forwarded[key] != s.Response {
		t.Fatalf("unexpected window: %+v", s)
	}
	for _, name := range []string{"b", "a", "c", "b"} {
		store.RecordForwarding(worker.ForwardingKey{Function: name}, 1)
	}
	if len(store.RegistrySnapshot().Local) != 0 || len(store.RegistrySnapshot().Forwarded) != 2 || store.RegistrySnapshot().Forwarded[key].Count != 0 {
		t.Fatal("eviction must remove all windows of a")
	}
}

func TestWorkerSLOWindow(t *testing.T) {
	store := worker.NewStoreWithWindows(3, 1)
	e := worker.Execution{Function: "resize", Success: true, Timing: worker.LocalTiming{Response: time.Second}}
	for _, target := range []float64{2, 1, 0.5, 0} {
		e.SLOTargetS = target
		store.RecordExecution(e)
	}
	e.Success = false
	e.SLOTargetS = 1
	store.RecordExecution(e)
	w := store.RegistrySnapshot().Local[worker.TimingKey{Function: e.Function}]
	total := store.Executions()
	if total.SLOMet != 2 || total.SLOViolated != 1 || w.SLOMet != 1 || w.SLOViolated != 1 || w.Response.Count != 3 {
		t.Fatalf("unexpected SLO counts: %+v %+v", total, w)
	}
}

func TestRecentInvocations(t *testing.T) {
	store := worker.NewStore()
	for _, name := range []string{"evicted", "first", "second", "third"} {
		store.RecordExecution(worker.Execution{Function: name, Success: true})
	}
	store.RecordOffloadResult("remote", true, false, time.Millisecond)
	store.RecordDrop("last", false, worker.QueueFull, time.Millisecond)
	recent := store.RecentInvocations()
	if len(recent) != 5 || !recent[0].Dropped || recent[0].Reason != worker.QueueFull || !recent[1].Remote || !recent[1].Async || recent[4].Function != "first" {
		t.Fatalf("unexpected completion order: %+v", recent)
	}
}

func TestTimingAcceptanceBeforeCompletion(t *testing.T) {
	store := worker.NewStoreWithWindows(3, 2)
	store.RecordLocalDecision("a", false)
	store.RecordLocalDecision("a", true)
	store.RecordOffloadTo("a", "CLOUD")
	if store.RegistrySnapshot().Destinations["CLOUD"] != 1 {
		t.Fatal("missing regional offload")
	}
	w := store.RegistrySnapshot().Functions[0].Workload
	if w.Accepted != 2 || w.AcceptedCold != 1 || w.Successes != 0 {
		t.Fatalf("invalid admissions: %+v", w)
	}
}
