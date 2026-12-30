package test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	lbapi "github.com/serverledge-faas/serverledge/internal/lb/api"
	"github.com/serverledge-faas/serverledge/internal/lb/proxy"
	"github.com/serverledge-faas/serverledge/internal/lb/routing"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

func TestLBMonitoring(t *testing.T) {
	requirePlatformProfile(t, "lb")
	fun := generalLBFunction(t, []string{"arm64"}, "")
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			io.WriteString(w, `{"TotalCPU":2,"TotalMemory":1024,"AvailableMemory":1024,"LastUpdateTime":1}`)
			return
		}
		switch r.URL.RawQuery {
		case "async":
			io.WriteString(w, `{"ReqId":"async-id"}`)
		case "reject":
			w.WriteHeader(429)
		case "error":
			w.WriteHeader(500)
		default:
			w.Header().Set("Serverledge-Node-Tag", "live")
			w.Header().Set("Serverledge-Warm-Start", "false")
			w.Header().Set("Serverledge-Response-Time-S", "0.00001")
			io.WriteString(w, "{}")
		}
	}))
	defer backend.Close()
	u, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	b := routing.NewArchitectureUnawareBalancer([]*middleware.ProxyTarget{{Name: t.Name(), URL: u, Meta: echo.Map{"arch": "arm64", "machine_tag": "live"}}})
	defer b.RemoveTarget(t.Name())
	e := echo.New()
	lbapi.RegisterRoutes(e, b, "test", false)
	proxy.Register(e, b, false, lbapi.IsLocalRoute)
	request := func(method, path string, status int) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
		if rec.Code != status {
			t.Fatalf("%s returned %d, want %d", path, rec.Code, status)
		}
		return rec
	}
	before := lbstats.Counters.Snapshot()
	initial := lbstats.RingTelemetry.SnapshotRing("live", false)
	path := "/invoke/" + fun.Name
	syncBefore := lbstats.SyncTimings.Snapshot()
	asyncBefore := lbstats.AsyncTimings.Snapshot()
	if r := request("POST", path, 200); r.Header().Get("Serverledge-Response-Time-S") != "" {
		t.Fatal("worker timing header leaked")
	}
	request("POST", path+"?async", 200)
	request("POST", path+"?reject", 429)
	request("POST", path+"?error", 500)
	backend.Close()
	request("POST", path, 502)
	monitor := func() {
		rec := request("GET", "/monitoring?reset=true", 200)
		var data struct {
			Version int `json:"schema_version"`
			Stats   struct {
				Rings []struct {
					ID        string `json:"ring_id"`
					Forwarded int    `json:"forwarded_total"`
				} `json:"rings"`
				Targets []struct {
					Tag    string `json:"machine_tag"`
					Errors int    `json:"errors_total"`
				} `json:"targets"`
				Functions []struct {
					Name   string `json:"function"`
					Recent []struct{ Result string }
				} `json:"functions"`
				Timing struct {
					Sync, Async struct {
						Window, Cumulative struct {
							Response, Routing, Proxy struct {
								Count int
								Sum   float64 `json:"sum_seconds"`
							}
							Worker struct {
								Count int
								Sum   float64 `json:"sum_seconds"`
							} `json:"worker_response"`
							Quantiles map[string]float64 `json:"response_quantiles_seconds"`
						}
					}
				} `json:"timing"`
				Traffic    map[string]any   `json:"traffic"`
				Errors     map[string]int64 `json:"errors"`
				Rejections map[string]int64 `json:"rejections"`
			} `json:"stats"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
		if data.Version != 1 || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("invalid monitoring contract")
		}
		stats := data.Stats
		if len(stats.Rings) != 1 || stats.Rings[0].ID != "all" || stats.Rings[0].Forwarded != 5 ||
			len(stats.Targets) != 1 || stats.Targets[0].Tag != "live" || stats.Targets[0].Errors != 2 ||
			len(stats.Functions) != 1 || stats.Functions[0].Name != fun.Name || len(stats.Functions[0].Recent) != 5 || stats.Functions[0].Recent[0].Result != "error" {
			t.Fatalf("unexpected live data: %s", rec.Body.String())
		}
		sync, async := data.Stats.Timing.Sync, data.Stats.Timing.Async
		if sync.Window.Response.Count != syncBefore.Window.Response.Count+1 || async.Window.Response.Count != asyncBefore.Window.Response.Count+1 ||
			!almostEqual(sync.Window.Response.Sum, sync.Window.Routing.Sum+sync.Window.Proxy.Sum, 1e-9) ||
			!almostEqual(sync.Window.Worker.Sum, syncBefore.Window.WorkerResponse.Sum.Seconds()+0.00001, 1e-9) || async.Window.Worker.Count != 0 ||
			sync.Cumulative.Response.Count != syncBefore.Cumulative.Response.Count+1 ||
			async.Cumulative.Response.Count != asyncBefore.Cumulative.Response.Count+1 ||
			!almostEqual(sync.Cumulative.Worker.Sum, syncBefore.Cumulative.WorkerResponse.Sum.Seconds()+0.00001, 1e-9) ||
			sync.Cumulative.Quantiles["p95"] <= 0 {
			t.Fatalf("unexpected timing windows: %+v", data.Stats.Timing)
		}
		expected := map[string]int64{
			"received_total":       before.InvokeRequests + 5,
			"non_invoke_total":     before.NonInvokeRequests,
			"completed_total":      before.CompletedRequests + 5,
			"forwarded_total":      before.Forwarded + 5,
			"cold_starts_total":    before.ColdStarts + 1,
			"async_accepted_total": before.AsyncAccepted + 1,
			"in_flight":            before.InFlight,
			"pending":              before.Pending,
		}
		for k, want := range expected {
			if got := data.Stats.Traffic[k]; got != float64(want) {
				t.Errorf("%s=%v, want %d", k, got, want)
			}
		}
		if data.Stats.Rejections["worker_total"] != before.WorkerRejections+1 || data.Stats.Errors["worker_total"] != before.WorkerErrors+1 || data.Stats.Errors["proxy_total"] != before.ProxyErrors+1 {
			t.Errorf("unexpected outcomes: %+v", data.Stats)
		}
	}
	monitor()
	if got := lbstats.RingTelemetry.SnapshotRing("live", false); got.RecentArrivals != initial.RecentArrivals+5 || got.BacklogCount != 0 || got.IntervalColdStartRate != 1 || got.IntervalRejections != initial.IntervalRejections+3 {
		t.Fatalf("IC observation changed: %+v", got)
	}
	request("GET", "/telemetry/rings/live?reset=true", 200)
	monitor()

	// A rejection before forwarding is not a worker 429 or a proxy failure.
	e = echo.New()
	empty := routing.NewArchitectureAwareBalancer(nil)
	lbapi.RegisterRoutes(e, empty, "test", true)
	proxy.Register(e, empty, true, lbapi.IsLocalRoute)
	rec := request("POST", path, 422)
	if got := rec.Header().Get(proxy.ErrorReasonHeader); got != string(proxy.ReasonHardwareNotSupported) {
		t.Fatalf("error reason header=%q, want %q", got, proxy.ReasonHardwareNotSupported)
	}
	if got := rec.Header().Get(proxy.ErrorOriginHeader); got != "lb" {
		t.Fatalf("error origin header=%q, want %q", got, "lb")
	}
	var errBody struct {
		Success bool   `json:"Success"`
		Reason  string `json:"Reason"`
		Origin  struct {
			Component string `json:"Component"`
		} `json:"Origin"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Success || errBody.Reason != string(proxy.ReasonHardwareNotSupported) || errBody.Origin.Component != "lb" {
		t.Fatalf("unexpected error JSON body: %s (err=%v)", rec.Body.String(), err)
	}
	// Unknown function returns 404 with function_not_found instead of panicking with 500.
	rec404 := request("POST", "/invoke/does-not-exist", 404)
	if got := rec404.Header().Get(proxy.ErrorReasonHeader); got != string(proxy.ReasonFunctionNotFound) || rec404.Header().Get(proxy.ErrorOriginHeader) != "lb" {
		t.Fatalf("unknown function reason=%q origin=%q, want %q / lb", got, rec404.Header().Get(proxy.ErrorOriginHeader), proxy.ReasonFunctionNotFound)
	}
	// Unaware balancer with no capacity returns 429 with no_capacity instead of panicking with 500.
	eUnaware := echo.New()
	emptyUnaware := routing.NewArchitectureUnawareBalancer(nil)
	lbapi.RegisterRoutes(eUnaware, emptyUnaware, "test", false)
	proxy.Register(eUnaware, emptyUnaware, false, lbapi.IsLocalRoute)
	reqUnaware := httptest.NewRequest("POST", path, nil)
	recUnaware := httptest.NewRecorder()
	eUnaware.ServeHTTP(recUnaware, reqUnaware)
	if recUnaware.Code != 429 || recUnaware.Header().Get(proxy.ErrorReasonHeader) != string(proxy.ReasonNoCapacity) || recUnaware.Header().Get(proxy.ErrorOriginHeader) != "lb" {
		t.Fatalf("unaware no-capacity: status=%d reason=%q origin=%q, want 429 / %q / lb",
			recUnaware.Code, recUnaware.Header().Get(proxy.ErrorReasonHeader), recUnaware.Header().Get(proxy.ErrorOriginHeader), proxy.ReasonNoCapacity)
	}
	empty.RegisterWakeRing("sleeping", "arm64", time.Second, nil)
	var idle struct {
		Stats struct {
			Rings []struct{ State string }
			MAB   map[string]any
		}
	}
	if err := json.Unmarshal(request("GET", "/monitoring", 200).Body.Bytes(), &idle); err != nil || len(idle.Stats.Rings) != 1 || idle.Stats.Rings[0].State != "idle" || (idle.Stats.MAB != nil) != (*lbTestMode == "MAB") {
		t.Fatalf("unexpected idle topology: %+v (%v)", idle, err)
	}
	after := lbstats.Counters.Snapshot()
	if after.NoCompatibleRing != before.NoCompatibleRing+1 || after.WorkerRejections != before.WorkerRejections+1 || after.Forwarded != before.Forwarded+5 || after.HTTP[4] != before.HTTP[4]+4 || after.HTTP[5] != before.HTTP[5]+2 || after.ConnectionFailures != before.ConnectionFailures+1 {
		t.Fatalf("unexpected terminal outcomes: %+v", after)
	}
}

func TestLBTimingWindow(t *testing.T) {
	var w lbstats.TimingWindow
	w.Record(lbstats.Timing{Response: time.Hour, WorkerResponse: time.Hour})
	for i := 1; i <= 500; i++ {
		sample := lbstats.Timing{Response: time.Duration(i) * time.Millisecond, Routing: time.Millisecond}
		if i == 500 {
			sample.WakeWait = 100 * time.Millisecond
		}
		w.Record(sample)
	}
	s := w.Snapshot()
	wStats := s.Window
	var bins uint64
	for _, n := range s.ResponseBinsNS {
		bins += n
	}
	if bins != 501 {
		t.Fatalf("expected 501 cumulative samples, got %d", bins)
	}
	if wStats.Response.Count != 500 || wStats.Response.Max != 500*time.Millisecond || wStats.ResponseQuantiles.P95 != 475*time.Millisecond ||
		wStats.WakeWait.Count != 1 || wStats.WorkerResponse.Count != 0 || wStats.Proxy.Sum+wStats.Routing.Sum+wStats.WakeWait.Sum != wStats.Response.Sum {
		t.Fatalf("invalid sliding window: %+v", wStats)
	}
	c := s.Cumulative
	if c.Response.Count != 501 || c.Response.Max != time.Hour || c.WorkerResponse.Count != 1 || c.WorkerResponse.Sum != time.Hour ||
		c.WakeWait.Count != 1 || c.Proxy.Sum+c.Routing.Sum+c.WakeWait.Sum != c.Response.Sum ||
		c.ResponseQuantiles.P95 < 455*time.Millisecond || c.ResponseQuantiles.P95 > 495*time.Millisecond {
		t.Fatalf("invalid cumulative timing summary: %+v", c)
	}
}

// A late response must not be attributed to a replacement with the same name.
func TestLBLiveGenerations(t *testing.T) {
	var r lbstats.Registry
	first := r.Begin("resize")
	first.Select("arm", 0.01)
	first.Forward("x86", "worker", time.Now())
	r.RemoveTarget("worker")
	for i := range lbstats.MaxFunctions {
		a := r.Begin(fmt.Sprint(i))
		a.Finish(lbstats.Timing{}, lbstats.Rejected, 429, time.Now())
	}
	current := r.Begin("resize")
	current.Select("arm", 0.01)
	current.Forward("x86", "worker", time.Now())
	first.Finish(lbstats.Timing{Response: time.Millisecond}, lbstats.Warm, 200, time.Now())
	v := r.Snapshot()
	if len(v.Functions) != lbstats.MaxFunctions || v.Functions[0].Completed != 0 || v.Targets["worker"].Completed != 0 || v.Targets["worker"].InFlight != 1 {
		t.Fatal("late completion reached the wrong generation")
	}
	current.Finish(lbstats.Timing{Response: 20 * time.Millisecond}, lbstats.Cold, 200, time.Now())
	v = r.Snapshot()
	f := v.Functions[0]
	if f.Pending != 0 || f.InFlight != 0 || f.Fallbacks != 1 || f.SLOViolated != 1 || f.SLOEvaluated != 1 ||
		v.Rings["arm"].FallbackOut != 2 || v.Rings["x86"].FallbackIn != 2 || v.Rings["x86"].Completed != 2 ||
		v.Routes[lbstats.Route{Selected: "arm", Forwarded: "x86"}] != 2 {
		t.Fatalf("incorrect fallback attribution: %+v", f)
	}
}

func TestLBLiveConcurrentSnapshots(t *testing.T) {
	var r lbstats.Registry
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 150 {
				a := r.Begin("f")
				a.Select("a", 0)
				a.Forward("a", "w", time.Now())
				a.Finish(lbstats.Timing{Response: time.Millisecond}, lbstats.Warm, 200, time.Now())
			}
		}()
	}
	for range 50 {
		v := r.Snapshot()
		for _, f := range v.Functions {
			f.Timings()
		}
	}
	wg.Wait()
	v := r.Snapshot()
	f := v.Functions[0]
	times, _ := f.Timings()
	if f.Completed != 600 || f.InFlight != 0 || f.Pending != 0 || len(f.Recent) != 5 ||
		times.Window.Response.Count != 500 || times.Cumulative.Response.Count != 600 ||
		times.Cumulative.ResponseQuantiles.P95 != time.Millisecond || v.Targets["w"].Completed != 600 {
		t.Fatalf("lost concurrent updates: %+v", f)
	}
}
