package test

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	lbapi "github.com/serverledge-faas/serverledge/internal/lb/api"
	"github.com/serverledge-faas/serverledge/internal/lb/proxy"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
)

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestRingTelemetryCompletionAndReset(t *testing.T) {
	tracker := lbstats.NewRingTelemetryTracker()
	tracker.EnsureRing("arm64")

	reqA := tracker.StartRequest("arm64")
	time.Sleep(10 * time.Millisecond)
	reqB := tracker.StartRequest("arm64")

	snap1 := tracker.SnapshotRing("arm64", true)

	if snap1.RingID != "arm64" {
		t.Fatalf("expected ring_id=arm64, got %q", snap1.RingID)
	}
	if snap1.RecentArrivals != 2 {
		t.Fatalf("expected 2 recent arrivals, got %d", snap1.RecentArrivals)
	}
	if snap1.BacklogCount != 2 {
		t.Fatalf("expected backlog_count=2, got %d", snap1.BacklogCount)
	}
	if !almostEqual(snap1.IntervalColdStartRate, 0.0, 1e-9) {
		t.Fatalf("expected interval_cold_start_rate=0.0 with no completed invocations, got %f", snap1.IntervalColdStartRate)
	}
	if !almostEqual(snap1.IntervalResponseTimeS, 0.0, 1e-9) {
		t.Fatalf("expected interval_response_time_s=0.0 before completion, got %f", snap1.IntervalResponseTimeS)
	}
	if snap1.IntervalRejections != 0 {
		t.Fatalf("expected 0 rejections in window 1, got %d", snap1.IntervalRejections)
	}
	if snap1.WindowDurationS <= 0 {
		t.Fatalf("expected positive window_duration_s, got %f", snap1.WindowDurationS)
	}

	tracker.FinishRequest(reqA, lbstats.Cold, 0.35)

	tracker.FinishRequest(reqB, lbstats.Warm, 0.15)
	tracker.FinishRequest(reqB, lbstats.Failed, 0) // Duplicate callback.
	tracker.RecordRejection("arm64")
	tracker.RecordRejection("arm64")

	snap2 := tracker.SnapshotRing("arm64", true)

	if snap2.RecentArrivals != 2 {
		t.Fatalf("expected 2 admission rejections in window 2, got %d", snap2.RecentArrivals)
	}
	if snap2.BacklogCount != 0 {
		t.Fatalf("expected backlog_count=0 after completions, got %d", snap2.BacklogCount)
	}
	if !almostEqual(snap2.IntervalColdStartRate, 0.5, 1e-9) {
		t.Fatalf("expected interval_cold_start_rate=0.5 (1 cold / 2 starts), got %f", snap2.IntervalColdStartRate)
	}
	if !almostEqual(snap2.IntervalResponseTimeS, 0.50, 1e-9) {
		t.Fatalf("expected interval_response_time_s=0.50 in window 2, got %f", snap2.IntervalResponseTimeS)
	}
	if snap2.IntervalRejections != 2 {
		t.Fatalf("expected 2 rejections in window 2, got %d", snap2.IntervalRejections)
	}
}

func TestRingTelemetryHTTPEndpoints(t *testing.T) {
	lbstats.RingTelemetry.Reset()
	t.Cleanup(lbstats.RingTelemetry.Reset)

	e := echo.New()
	lbapi.RegisterTelemetryRoutes(e)

	handle := lbstats.RingTelemetry.StartRequest("amd64")
	lbstats.RingTelemetry.RecordRejection("arm64")
	lbstats.RingTelemetry.RecordRejection("")

	// GET /telemetry/rings without reset should report both rings.
	req := httptest.NewRequest(http.MethodGet, lbapi.TelemetryRingsPath, nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from %s, got %d: %s", lbapi.TelemetryRingsPath, rec.Code, rec.Body.String())
	}

	var zoneSnap lbtelemetry.ZoneTelemetrySnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &zoneSnap); err != nil {
		t.Fatalf("failed to decode ZoneTelemetrySnapshot: %v", err)
	}
	if zoneSnap.Rings["amd64"].BacklogCount != 1 || zoneSnap.Rings["amd64"].RecentArrivals != 1 {
		t.Fatalf("unexpected amd64 snapshot: %+v", zoneSnap.Rings["amd64"])
	}
	if zoneSnap.Rings["arm64"].IntervalRejections != 1 || zoneSnap.Rings["arm64"].RecentArrivals != 1 {
		t.Fatalf("unexpected arm64 snapshot: %+v", zoneSnap.Rings["arm64"])
	}

	// GET /telemetry/rings/arm64?reset=true should return the rejection and clear window counters.
	reqArm := httptest.NewRequest(http.MethodGet, "/telemetry/rings/arm64?reset=true", nil)
	recArm := httptest.NewRecorder()
	e.ServeHTTP(recArm, reqArm)
	if recArm.Code != http.StatusOK {
		t.Fatalf("expected 200 for arm64 telemetry, got %d", recArm.Code)
	}
	var armSnap lbtelemetry.RingTelemetrySnapshot
	if err := json.Unmarshal(recArm.Body.Bytes(), &armSnap); err != nil {
		t.Fatalf("failed to decode arm64 snapshot: %v", err)
	}
	if armSnap.IntervalRejections != 1 {
		t.Fatalf("expected 1 rejection before reset, got %d", armSnap.IntervalRejections)
	}

	// Subsequent read must show 0 rejections after reset.
	reqArm2 := httptest.NewRequest(http.MethodGet, "/telemetry/rings/arm64", nil)
	recArm2 := httptest.NewRecorder()
	e.ServeHTTP(recArm2, reqArm2)
	var armSnap2 lbtelemetry.RingTelemetrySnapshot
	if err := json.Unmarshal(recArm2.Body.Bytes(), &armSnap2); err != nil {
		t.Fatalf("failed to decode arm64 post-reset snapshot: %v", err)
	}
	if armSnap2.IntervalRejections != 0 || armSnap2.RecentArrivals != 0 {
		t.Fatalf("expected counters cleared after reset, got %+v", armSnap2)
	}

	// Completing the amd64 request clears its backlog.
	lbstats.RingTelemetry.FinishRequest(handle, lbstats.Other, 0)
	reqAmd := httptest.NewRequest(http.MethodGet, "/telemetry/rings/amd64", nil)
	recAmd := httptest.NewRecorder()
	e.ServeHTTP(recAmd, reqAmd)
	var amdSnap lbtelemetry.RingTelemetrySnapshot
	if err := json.Unmarshal(recAmd.Body.Bytes(), &amdSnap); err != nil {
		t.Fatalf("failed to decode amd64 snapshot: %v", err)
	}
	if amdSnap.BacklogCount != 0 {
		t.Fatalf("expected amd64 backlog_count=0 after finish, got %d", amdSnap.BacklogCount)
	}

	recZone := httptest.NewRecorder()
	e.ServeHTTP(recZone, httptest.NewRequest(http.MethodGet, "/telemetry/zone", nil))
	var zone lbtelemetry.ZoneCounters
	if err := json.Unmarshal(recZone.Body.Bytes(), &zone); err != nil || zone.InstanceID == "" || zone.UnassignedRejections != 1 || amdSnap.Zone == nil || *amdSnap.Zone != zone {
		t.Fatalf("shared counters changed after reset: %+v %+v", zone, amdSnap.Zone)
	}

	// Unknown ring returns a clean zero snapshot (not 404).
	reqUnknown := httptest.NewRequest(http.MethodGet, "/telemetry/rings/idle-pool", nil)
	recUnknown := httptest.NewRecorder()
	e.ServeHTTP(recUnknown, reqUnknown)
	if recUnknown.Code != http.StatusOK {
		t.Fatalf("expected 200 for idle ring, got %d", recUnknown.Code)
	}
	var unknownSnap lbtelemetry.RingTelemetrySnapshot
	if err := json.Unmarshal(recUnknown.Body.Bytes(), &unknownSnap); err != nil {
		t.Fatalf("failed to decode idle ring snapshot: %v", err)
	}
	if unknownSnap.RingID != "idle-pool" || unknownSnap.RecentArrivals != 0 || unknownSnap.BacklogCount != 0 {
		t.Fatalf("unexpected idle ring snapshot: %+v", unknownSnap)
	}
}

type heldBalancer struct {
	middleware.ProxyBalancer
	target *middleware.ProxyTarget
	held   lbtelemetry.RingTelemetrySnapshot
}

func (b *heldBalancer) Next(c echo.Context) *middleware.ProxyTarget {
	proxy.Hold(c, "edge-x86")
	b.held = lbstats.RingTelemetry.SnapshotRing("edge-x86", true)
	proxy.Forward(c, "edge-x86", "edge-x86", "worker", time.Second)
	return b.target
}

func TestRingTelemetryHeldCompletion(t *testing.T) {
	// One second held, 1.5 s on the worker, 2 s SLO: only 0.5 s is late.
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Serverledge-Warm-Start", "false")
		w.Header().Set("Serverledge-Latency-Cost-S", "0")
		w.Header().Set("Serverledge-Latency-Delta-S", "-0.5")
		w.Write([]byte("{}"))
	}))
	defer backend.Close()
	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	b := &heldBalancer{target: &middleware.ProxyTarget{Name: "worker", URL: target}}
	e := echo.New()
	proxy.Register(e, b, false, nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/invoke/test", nil))
	if rec.Code != 200 || rec.Header().Get("Serverledge-Latency-Delta-S") != "" {
		t.Fatal(rec)
	}
	done := lbstats.RingTelemetry.SnapshotRing("edge-x86", true)
	if b.held.RecentArrivals != 1 || b.held.BacklogCount != 1 || b.held.IntervalColdStartRate != 0 ||
		done.RecentArrivals != 0 || done.BacklogCount != 0 || done.IntervalColdStartRate != 1 || done.IntervalResponseTimeS != 0.5 {
		t.Fatalf("hold=%+v done=%+v", b.held, done)
	}
}
