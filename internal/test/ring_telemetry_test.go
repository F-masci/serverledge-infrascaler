package test

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/lb"
)

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestRingTelemetryPiecewiseIntegralAndReset(t *testing.T) {
	tracker := lb.NewRingTelemetryTracker()
	tracker.EnsureRing("arm64")

	startA := time.Now()
	reqA := tracker.StartRequest("arm64")
	time.Sleep(40 * time.Millisecond)

	startB := time.Now()
	reqB := tracker.StartRequest("arm64")
	time.Sleep(40 * time.Millisecond)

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
	if snap1.IntervalDelayReqS <= 0 {
		t.Fatalf("expected positive interval_delay_req_s in window 1, got %f", snap1.IntervalDelayReqS)
	}
	if snap1.IntervalRejections != 0 {
		t.Fatalf("expected 0 rejections in window 1, got %d", snap1.IntervalRejections)
	}
	if snap1.WindowDurationS <= 0 {
		t.Fatalf("expected positive window_duration_s, got %f", snap1.WindowDurationS)
	}

	time.Sleep(40 * time.Millisecond)
	tracker.RecordInvocationStart("arm64", true)
	tracker.FinishRequest(reqA, false)
	endA := time.Now()

	time.Sleep(40 * time.Millisecond)
	tracker.RecordInvocationStart("arm64", false)
	tracker.FinishRequest(reqB, true)
	endB := time.Now()
	tracker.RecordRejection("arm64")

	snap2 := tracker.SnapshotRing("arm64", true)

	if snap2.RecentArrivals != 1 {
		t.Fatalf("expected 1 recent arrival in window 2 (admission rejection), got %d", snap2.RecentArrivals)
	}
	if snap2.BacklogCount != 0 {
		t.Fatalf("expected backlog_count=0 after completions, got %d", snap2.BacklogCount)
	}
	if !almostEqual(snap2.IntervalColdStartRate, 0.5, 1e-9) {
		t.Fatalf("expected interval_cold_start_rate=0.5 (1 cold / 2 starts), got %f", snap2.IntervalColdStartRate)
	}
	if snap2.IntervalDelayReqS <= 0 {
		t.Fatalf("expected positive interval_delay_req_s in window 2, got %f", snap2.IntervalDelayReqS)
	}
	if snap2.IntervalRejections != 2 {
		t.Fatalf("expected 2 rejections in window 2, got %d", snap2.IntervalRejections)
	}

	// Total integrated delay across both windows must match the sum of individual residence times.
	expectedTotal := endA.Sub(startA).Seconds() + endB.Sub(startB).Seconds()
	totalDelay := snap1.IntervalDelayReqS + snap2.IntervalDelayReqS
	if !almostEqual(totalDelay, expectedTotal, 0.01) {
		t.Fatalf("expected total integrated delay ~%.4f req*s, got %.4f req*s", expectedTotal, totalDelay)
	}
}

func TestRingTelemetryHTTPEndpoints(t *testing.T) {
	lb.RingTelemetry.Reset()
	t.Cleanup(lb.RingTelemetry.Reset)

	e := echo.New()
	lb.RegisterTelemetryRoutes(e)

	handle := lb.RingTelemetry.StartRequest("amd64")
	lb.RingTelemetry.RecordRejection("arm64")

	// GET /telemetry/rings without reset should report both rings.
	req := httptest.NewRequest(http.MethodGet, lb.TelemetryRingsPath, nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from %s, got %d: %s", lb.TelemetryRingsPath, rec.Code, rec.Body.String())
	}

	var zoneSnap lb.ZoneTelemetrySnapshot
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
	var armSnap lb.RingTelemetrySnapshot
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
	var armSnap2 lb.RingTelemetrySnapshot
	if err := json.Unmarshal(recArm2.Body.Bytes(), &armSnap2); err != nil {
		t.Fatalf("failed to decode arm64 post-reset snapshot: %v", err)
	}
	if armSnap2.IntervalRejections != 0 || armSnap2.RecentArrivals != 0 {
		t.Fatalf("expected counters cleared after reset, got %+v", armSnap2)
	}

	// Completing the amd64 request clears its backlog.
	lb.RingTelemetry.FinishRequest(handle, false)
	reqAmd := httptest.NewRequest(http.MethodGet, "/telemetry/rings/amd64", nil)
	recAmd := httptest.NewRecorder()
	e.ServeHTTP(recAmd, reqAmd)
	var amdSnap lb.RingTelemetrySnapshot
	if err := json.Unmarshal(recAmd.Body.Bytes(), &amdSnap); err != nil {
		t.Fatalf("failed to decode amd64 snapshot: %v", err)
	}
	if amdSnap.BacklogCount != 0 {
		t.Fatalf("expected amd64 backlog_count=0 after finish, got %d", amdSnap.BacklogCount)
	}

	// Unknown ring returns a clean zero snapshot (not 404).
	reqUnknown := httptest.NewRequest(http.MethodGet, "/telemetry/rings/idle-pool", nil)
	recUnknown := httptest.NewRecorder()
	e.ServeHTTP(recUnknown, reqUnknown)
	if recUnknown.Code != http.StatusOK {
		t.Fatalf("expected 200 for idle ring, got %d", recUnknown.Code)
	}
	var unknownSnap lb.RingTelemetrySnapshot
	if err := json.Unmarshal(recUnknown.Body.Bytes(), &unknownSnap); err != nil {
		t.Fatalf("failed to decode idle ring snapshot: %v", err)
	}
	if unknownSnap.RingID != "idle-pool" || unknownSnap.RecentArrivals != 0 || unknownSnap.BacklogCount != 0 {
		t.Fatalf("unexpected idle ring snapshot: %+v", unknownSnap)
	}
}
