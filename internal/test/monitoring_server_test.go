package test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/monitoring/api"
	"github.com/serverledge-faas/serverledge/internal/monitoring/collector"
	"github.com/serverledge-faas/serverledge/internal/monitoring/discovery"
	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/monitoring/store"
	worker "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
	"github.com/serverledge-faas/serverledge/utils"
	"github.com/stretchr/testify/require"
)

func TestMonitoringZone(t *testing.T) {
	db := store.New("ROME", time.Second, 3*time.Second, 2)
	a := model.Target{ID: "a", Kind: model.Worker, URL: "http://a"}
	b := model.Target{ID: "b", Kind: model.Worker, URL: "http://b"}
	lb := model.Target{ID: "lb", Kind: model.LB, URL: "http://lb"}
	db.Reconcile([]model.Target{a, b, lb}, true)
	now := time.Now()
	for i := 0; i < 3; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		for _, target := range []model.Target{a, b} {
			cpus := 2.
			if target == b {
				cpus = 8
			}
			stats := &worker.Stats{TotalCPUs: cpus, UsedCPUs: 2, InvocationsOK: int64(i * 4), Functions: []worker.Function{{Function: "fn", Generation: uint64(i / 2), Workload: worker.Workload{Successes: uint64(i * 4)}}}}
			db.Apply(target, at, &model.Sample{At: at, Instance: "initial", Worker: stats}, "")
		}
		db.Apply(lb, at, &model.Sample{At: at, Instance: "lb", Ingress: uint64(i * 6), LocalRejected: uint64(i), UpstreamRejected: uint64(i * 2), LBErrors: uint64(i)}, "")
		db.Publish(at, model.Round{})
		if i == 0 {
			require.Nil(t, db.View().Zone.Rates)
		}
		if i == 1 {
			require.Equal(t, 8., *db.Functions()[0].Executions)
			detail := db.Function("fn")
			require.Equal(t, db.Functions()[0], detail.Function)
			require.Len(t, detail.Sources, 2)
			require.Equal(t, 4., *detail.Sources[0].Executions)
		}
	}
	v := db.View()
	require.Equal(t, 8., v.Zone.Rates.Executions)
	require.Equal(t, 6., *v.Zone.Ingress)
	require.Equal(t, 1., *v.Zone.LocalRejected)
	require.Equal(t, 2., *v.Zone.UpstreamRejected)
	require.Equal(t, 3., *v.Zone.Rejected)
	require.Equal(t, 1., *v.Zone.LBErrors)
	require.Equal(t, 0.4, v.Zone.CPU/v.Zone.CPUs)
	require.Nil(t, db.Functions()[0].Executions)
	history := db.Function("fn").History
	require.Len(t, history, 2)
	require.Equal(t, 8., *history[0].Executions)
	require.Nil(t, history[1].Executions)
	require.Len(t, v.History, 2)
	require.Equal(t, now.Add(time.Second), v.History[0].At)
	db.Reconcile(nil, false)
	require.Len(t, db.View().Components, 3)
	at := now.Add(3 * time.Second)
	db.Apply(a, at, &model.Sample{At: at, Instance: "new", Worker: &worker.Stats{TotalCPUs: 2}}, "")
	db.Apply(b, at, nil, "timeout")
	db.Publish(at, model.Round{})
	require.Nil(t, db.View().Zone.Rates)
	require.Equal(t, 1, db.View().Zone.Online)
	db.Publish(at.Add(4*time.Second), model.Round{})
	require.Zero(t, db.View().Zone.Online)
	db.Reconcile(nil, true)
	db.Apply(b, at, nil, "late")
	require.Empty(t, db.View().Components)
}

func TestMonitoringDiscoveryAndStream(t *testing.T) {
	area := fmt.Sprintf("MON-%d", time.Now().UnixNano())
	client, err := utils.GetEtcdClient()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db := store.New(area, time.Second, 3*time.Second, 3)
	r := discovery.Registry{Client: client, Area: area, Reconcile: time.Minute}
	go r.Run(ctx, db.Reconcile)
	require.Eventually(t, func() bool { return db.View().DiscoveryOK }, 3*time.Second, 10*time.Millisecond)
	var slow atomic.Bool
	workerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow.Load() {
			time.Sleep(120 * time.Millisecond)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path != "/monitoring" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(worker.Snapshot{NodeID: "w", Area: area, InstanceID: "one", SchemaVersion: 1, SampledAt: time.Now(), Stats: worker.Stats{TotalCPUs: 2}})
	}))
	defer workerServer.Close()
	key := publishTestPeer(t, area, "w", "arm", "arm64", workerServer.Listener.Addr().String(), 0)
	require.Eventually(t, func() bool { return len(db.Targets()) == 1 }, 3*time.Second, 10*time.Millisecond)
	e := echo.New()
	api.Routes(ctx, e, db)
	srv := httptest.NewServer(e)
	defer srv.Close()
	stream, err := (&http.Client{Timeout: 4 * time.Second}).Get(srv.URL + "/api/v1/events")
	require.NoError(t, err)
	defer stream.Body.Close()
	scan := bufio.NewScanner(stream.Body)
	next := func() string {
		for scan.Scan() {
			if strings.HasPrefix(scan.Text(), "data: ") {
				return scan.Text()
			}
		}
		t.Fatal("stream ended", scan.Err())
		return ""
	}
	initial := next()
	c := collector.Collector{Area: area, Store: db, Parallel: 2, Interval: 100 * time.Millisecond, Client: workerServer.Client(), OnRound: db.Publish}
	go c.Run(ctx)
	require.Eventually(t, func() bool { return db.View().Zone.Online == 1 }, 2*time.Second, 10*time.Millisecond)
	view := db.View()
	require.Equal(t, 1, view.Round.Targets)
	require.Zero(t, view.Round.Failed)
	require.Positive(t, view.Round.Duration)
	detail, ok := db.Detail("workers/w")
	require.True(t, ok)
	require.NotEmpty(t, view.Instance)
	require.Equal(t, view.Instance, detail.Instance)
	require.NotEqual(t, view.Instance, store.New(area, time.Second, time.Second, 1).View().Instance)
	require.NotEqual(t, initial, next())
	for _, path := range []string{"zone", "workers/w", "snapshot", "functions", "rings/arm", "load-balancers", "controllers", "activity", "history", "topology"} {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/"+path, nil))
		require.Equal(t, 200, rec.Code, path)
		require.True(t, json.Valid(rec.Body.Bytes()))
		require.NotContains(t, rec.Body.String(), workerServer.Listener.Addr().String())
	}
	slow.Store(true)
	require.Eventually(t, func() bool {
		v := db.View()
		return v.Round.Overrun && v.Round.Failed == 1 && v.Zone.Online == 0
	}, 2*time.Second, 10*time.Millisecond)
	_, err = client.Delete(ctx, key)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(db.Targets()) == 0 }, 3*time.Second, 10*time.Millisecond)
	ic, ok := discovery.Parse(area, "registry/"+area+"/__ic/arm/i", []byte("127.0.0.1;50051;0;arm64;arm;2;monitoring=8020"))
	require.True(t, ok)
	require.Equal(t, "http://127.0.0.1:8020/monitoring", ic.URL)
	old, _ := discovery.Parse(area, "registry/"+area+"/__ic/arm/i", []byte("127.0.0.1;50051;0;arm64;arm"))
	require.Empty(t, old.URL)
}

func BenchmarkMonitoringSnapshot(b *testing.B) {
	db := store.New("ROME", 2*time.Second, 6*time.Second, 150)
	targets := make([]model.Target, 100)
	for i := range targets {
		targets[i] = model.Target{ID: fmt.Sprint(i), Kind: model.Worker, URL: "http://worker"}
	}
	db.Reconcile(targets, true)
	now := time.Now()
	for i := 0; i < 150; i++ {
		at := now.Add(time.Duration(i) * 2 * time.Second)
		for _, t := range targets {
			db.Apply(t, at, &model.Sample{At: at, Instance: "instance", Worker: &worker.Stats{TotalCPUs: 4, UsedCPUs: 2, InvocationsOK: int64(i)}}, "")
		}
		db.Publish(at, model.Round{})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := json.Marshal(db.View()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestMonitoringOptionalSources(t *testing.T) {
	payload := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, <-payload) }))
	defer server.Close()
	c := collector.Collector{Area: "ROME", Client: server.Client()}
	for _, tc := range []struct {
		kind          model.Kind
		version       int
		stats, reason string
	}{
		{model.LB, 1, `{"traffic":{"received_total":42},"rejections":{"local_total":1,"worker_total":2},"errors":{"proxy_total":3,"connection_failures_total":1,"upstream_timeouts_total":2}}`, ""},
		{model.IC, 1, `{"pool":{"nodes":{"ready":0}}}`, ""},
		{model.Worker, 2, `{}`, "unsupported"},
		{model.LB, 1, `{}`, "invalid traffic"},
	} {
		payload <- fmt.Sprintf(`{"schema_version":%d,"node_id":"id","instance_id":"one","area":"ROME","sampled_at":"2026-01-01T10:00:00Z","stats":%s}`, tc.version, tc.stats)
		s, why := c.Fetch(context.Background(), model.Target{URL: server.URL, ID: "id", Kind: tc.kind})
		require.Equal(t, tc.reason, why)
		if why == "" && tc.kind == model.LB {
			require.Equal(t, uint64(42), s.Ingress)
			require.Equal(t, uint64(1), s.LocalRejected)
			require.Equal(t, uint64(2), s.UpstreamRejected)
			require.Equal(t, uint64(3), s.LBErrors)
		}
	}
}

func TestMonitoringTemporalCoverage(t *testing.T) {
	db := store.New("ROME", time.Second, 3*time.Second, 10)
	a, b := model.Target{ID: "a", Kind: model.Worker, URL: "a"}, model.Target{ID: "b", Kind: model.Worker, URL: "b"}
	db.Reconcile([]model.Target{a, b}, true)
	now := time.Now()
	for i := int64(0); i <= 1; i++ {
		at := now.Add(time.Duration(i) * 1250 * time.Millisecond)
		for _, target := range []model.Target{a, b} {
			stats := &worker.Stats{TotalMemMB: 100, BusyMemMB: 30, WarmMemMB: 10, ResourceUsage: &worker.Usage{Memory: &worker.Memory{Used: 5, Total: 10}, CPU: &worker.CPU{Cores: 1, Busy: 1}}}
			if target == a {
				stats.InvocationsOK = 9 * i
				stats.WarmStarts = 9 * i
				stats.SLOEvaluated = 9 * i
				stats.SLOViolated = i
			} else {
				stats.InvocationsFail = i
				stats.ColdStarts = i
				stats.LocalDecisions = 4 * i
				stats.Offloads = 5 * i
				stats.Drops = i
				stats.ResourceUsage.CPU = &worker.CPU{Cores: 3}
			}
			db.Apply(target, at, &model.Sample{At: at, Instance: "initial", Worker: stats}, "")
		}
		db.Publish(at, model.Round{})
	}
	z := db.View().Zone
	require.Equal(t, 0.25, *z.Usage)
	require.EqualValues(t, 20, z.HostTotal)
	require.EqualValues(t, 120, z.FreeMB)
	require.EqualValues(t, 140, z.AvailableMB)
	require.Equal(t, 0.1, *z.Quality.Failure)
	require.InDelta(t, 1./10, *z.Quality.Drop, 1e-9)
	require.Equal(t, 1.25, z.Quality.Seconds)
	require.Equal(t, 60., z.Quality.Window)
	require.Equal(t, 0.1, *z.Quality.ColdStart)
	require.Equal(t, 1./9, *z.Quality.SLO)
	db.Publish(now.Add(2*time.Second), model.Round{})
	v := db.View()
	require.Nil(t, v.Zone.Rates)
	require.Equal(t, 1.25, v.Zone.Quality.Seconds)
	require.Equal(t, 2, v.History[2].Sources.Online)
	require.Zero(t, v.History[2].Sources.Reporting)
	require.EqualValues(t, 10, v.Zone.Quality.Executions)
	db.Publish(now.Add(5*time.Second), model.Round{})
	require.Equal(t, "stale", db.View().Zone.Status)
	at := now.Add(6 * time.Second)
	db.Apply(a, at, &model.Sample{At: at, Instance: "initial", Worker: &worker.Stats{InvocationsOK: 99, WarmStarts: 99, SLOEvaluated: 99, SLOViolated: 2}}, "")
	db.Publish(at, model.Round{})
	require.Nil(t, db.View().Zone.Rates)
	require.Equal(t, "partial", db.View().Zone.Status)
	db.Publish(now.Add(61*time.Second), model.Round{})
	require.Equal(t, 0.25, db.View().Zone.Quality.Seconds)
	db.Publish(now.Add(61250*time.Millisecond), model.Round{})
	require.Nil(t, db.View().Zone.Quality.Failure)
}

func TestMonitoringRetention(t *testing.T) {
	db := store.New("ROME", time.Second, 3*time.Second, 3)
	db.FunctionLimit = 2
	a := model.Target{ID: "a", Kind: model.Worker, URL: "a"}
	db.Reconcile([]model.Target{a}, true)
	now := time.Now()
	for i := 0; i < 2; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		db.Apply(a, at, &model.Sample{At: at, Worker: &worker.Stats{Functions: []worker.Function{{Function: "idle"}, {Function: "work", Workload: worker.Workload{Successes: uint64(i)}}}}, WithTiming: map[string]bool{"work": true}}, "")
		db.Publish(at, model.Round{})
	}
	require.Empty(t, db.Function("idle").History)
	require.Equal(t, 1, db.Functions()[1].Timing)
	db.Reconcile(nil, true)
	db.Publish(now.Add(2*time.Second), model.Round{})
	h := db.Function("work").History
	require.Len(t, h, 2)
	require.Nil(t, h[1].Executions)
	db.Publish(now.Add(4*time.Second), model.Round{})
	require.Empty(t, db.Function("work").History)
}

func TestMonitoringRecordingFreshSamples(t *testing.T) {
	db := store.New("ROME", time.Second, 3*time.Second, 2)
	target := model.Target{ID: "ic", Kind: model.IC, URL: "http://private"}
	db.Reconcile([]model.Target{target}, true)
	now := time.Now()
	db.Apply(target, now, &model.Sample{At: now, Instance: "one", Body: json.RawMessage(`{"instance_id":"one"}`)}, "")
	first := db.PublishFrame(now, model.Round{Targets: 1}, "pilot")
	require.Equal(t, db.View().Revision, first.Revision)
	db.Apply(target, now.Add(time.Second), nil, "timeout")
	second := db.PublishFrame(now.Add(time.Second), model.Round{Targets: 1, Failed: 1}, "pilot")
	require.Empty(t, second.Snapshots)
	require.Equal(t, "stale", second.Components[0].State)
	require.JSONEq(t, `{"instance_id":"one"}`, string(first.Snapshots[target.Key()]))
	body, err := json.Marshal(first)
	require.NoError(t, err)
	require.NotContains(t, string(body), target.URL)
}
