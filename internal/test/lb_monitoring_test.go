package test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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
			w.WriteHeader(503)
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
	request("POST", path+"?error", 503)
	backend.Close()
	request("POST", path, 502)
	monitor := func() {
		rec := request("GET", "/monitoring?reset=true", 200)
		var data struct {
			Version int `json:"schema_version"`
			Stats   struct {
				Timing struct {
					Sync, Async struct {
						Response, Routing, Proxy struct {
							Count int
							Sum   float64 `json:"sum_seconds"`
						}
						Worker struct {
							Count int
							Sum   float64 `json:"sum_seconds"`
						} `json:"worker_response"`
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
		sync, async := data.Stats.Timing.Sync, data.Stats.Timing.Async
		if sync.Response.Count != syncBefore.Response.Count+1 || async.Response.Count != asyncBefore.Response.Count+1 ||
			!almostEqual(sync.Response.Sum, sync.Routing.Sum+sync.Proxy.Sum, 1e-9) ||
			!almostEqual(sync.Worker.Sum, syncBefore.WorkerResponse.Sum.Seconds()+0.00001, 1e-9) || async.Worker.Count != 0 {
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
	if got := lbstats.RingTelemetry.SnapshotRing("live", false); got.RecentArrivals != initial.RecentArrivals+5 || got.BacklogCount != 0 || got.IntervalColdStartRate != 1 {
		t.Fatalf("IC observation changed: %+v", got)
	}
	request("GET", "/telemetry/rings/live?reset=true", 200)
	monitor()

	// A rejection before forwarding is not a worker 429 or a proxy failure.
	e = echo.New()
	empty := routing.NewArchitectureAwareBalancer(nil)
	lbapi.RegisterRoutes(e, empty, "test", true)
	proxy.Register(e, empty, true, lbapi.IsLocalRoute)
	request("POST", path, 429)
	after := lbstats.Counters.Snapshot()
	if after.NoCompatibleRing != before.NoCompatibleRing+1 || after.WorkerRejections != before.WorkerRejections+1 || after.Forwarded != before.Forwarded+5 || after.HTTP[4] != before.HTTP[4]+2 || after.HTTP[5] != before.HTTP[5]+2 || after.ConnectionFailures != before.ConnectionFailures+1 {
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
	if s.Response.Count != 500 || s.Response.Max != 500*time.Millisecond || s.ResponseQuantiles.P95 != 475*time.Millisecond ||
		s.WakeWait.Count != 1 || s.WorkerResponse.Count != 0 || s.Proxy.Sum+s.Routing.Sum+s.WakeWait.Sum != s.Response.Sum {
		t.Fatalf("invalid sliding window: %+v", s)
	}
}
