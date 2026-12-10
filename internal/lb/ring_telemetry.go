package lb

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
)

const (
	TelemetryRingsPath   = "/telemetry/rings"
	TelemetryRingByID    = "/telemetry/rings/:ring"
	telemetryHandleKey   = "serverledge.telemetry_handle"
	telemetryPathPrefix  = "/telemetry/"
)

// RingTelemetrySnapshot captures the traffic metrics of a single ring over the
// current observation window (matching the traffic fields of RingObservation).
type RingTelemetrySnapshot struct {
	RingID                string  `json:"ring_id"`
	RecentArrivals        int64   `json:"recent_arrivals"`
	BacklogCount          int64   `json:"backlog_count"`
	IntervalDelayReqS     float64 `json:"interval_delay_req_s"`
	IntervalRejections    int64   `json:"interval_rejections"`
	IntervalColdStartRate float64 `json:"interval_cold_start_rate"`
	WindowDurationS       float64 `json:"window_duration_s"`
}

// ZoneTelemetrySnapshot aggregates snapshots for all known rings at a single timestamp.
type ZoneTelemetrySnapshot struct {
	TimestampS float64                          `json:"timestamp_s"`
	Rings      map[string]RingTelemetrySnapshot `json:"rings"`
}

// RingRequestHandle identifies an in-flight request tracked by RingTelemetryTracker.
type RingRequestHandle struct {
	RingID string
	SeqID  uint64
}

type inFlightRequest struct {
	startedAt time.Time
	sloTarget time.Duration
}

type ringTelemetryState struct {
	windowStart         time.Time
	lastIntegralAt      time.Time
	recentArrivals      int64
	intervalRejections  int64
	intervalDelayReqS   float64
	intervalInvocations int64
	intervalColdStarts  int64
	inFlight            map[uint64]inFlightRequest
}

func newRingTelemetryState(now time.Time) *ringTelemetryState {
	return &ringTelemetryState{
		windowStart:    now,
		lastIntegralAt: now,
		inFlight:       make(map[uint64]inFlightRequest),
	}
}

// advanceIntegral accumulates per-request QoS delay into intervalDelayReqS up to now.
// When sloMode is false, integrates all in-flight time (len(inFlight) * dt).
// When sloMode is true, integrates only excess time beyond each request's sloTarget,
// skipping functions that have no SLO configured (sloTarget <= 0).
func (s *ringTelemetryState) advanceIntegral(now time.Time, sloMode bool) {
	if !s.lastIntegralAt.IsZero() && now.After(s.lastIntegralAt) {
		if !sloMode {
			dt := now.Sub(s.lastIntegralAt).Seconds()
			s.intervalDelayReqS += float64(len(s.inFlight)) * dt
		} else {
			for _, req := range s.inFlight {
				if req.sloTarget <= 0 {
					continue
				}
				effStart := req.startedAt.Add(req.sloTarget)
				if effStart.Before(s.lastIntegralAt) {
					effStart = s.lastIntegralAt
				}
				if now.After(effStart) {
					s.intervalDelayReqS += now.Sub(effStart).Seconds()
				}
			}
		}
	}
	s.lastIntegralAt = now
}

func (s *ringTelemetryState) snapshot(ringID string, now time.Time, reset bool, sloMode bool) RingTelemetrySnapshot {
	s.advanceIntegral(now, sloMode)

	windowDurationS := 0.0
	if !s.windowStart.IsZero() && now.After(s.windowStart) {
		windowDurationS = now.Sub(s.windowStart).Seconds()
	}

	coldStartRate := 0.0
	if s.intervalInvocations > 0 {
		coldStartRate = float64(s.intervalColdStarts) / float64(s.intervalInvocations)
	}

	snap := RingTelemetrySnapshot{
		RingID:                ringID,
		RecentArrivals:        s.recentArrivals,
		BacklogCount:          int64(len(s.inFlight)),
		IntervalDelayReqS:     s.intervalDelayReqS,
		IntervalRejections:    s.intervalRejections,
		IntervalColdStartRate: coldStartRate,
		WindowDurationS:       windowDurationS,
	}

	if reset {
		// Reset interval accumulators for the next control window while keeping
		// still-pending requests intact in s.inFlight.
		s.recentArrivals = 0
		s.intervalRejections = 0
		s.intervalDelayReqS = 0
		s.intervalInvocations = 0
		s.intervalColdStarts = 0
		s.windowStart = now
		s.lastIntegralAt = now
	}

	return snap
}

// RingTelemetryTracker maintains per-ring arrivals, in-flight backlog,
// piecewise-exact waiting-time integrals, and rejections for the load balancer.
type RingTelemetryTracker struct {
	mu      sync.Mutex
	nextSeq uint64
	sloMode bool
	rings   map[string]*ringTelemetryState
}

// NewRingTelemetryTracker creates a new per-ring telemetry tracker.
func NewRingTelemetryTracker() *RingTelemetryTracker {
	return &RingTelemetryTracker{
		rings: make(map[string]*ringTelemetryState),
	}
}

// SetSLOMode enables or disables per-function SLO-excess delay integration.
// When enabled, requests from functions without an SLO (sloTarget <= 0) are not counted.
func (t *RingTelemetryTracker) SetSLOMode(enabled bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sloMode = enabled
}

// RingTelemetry is the package-level tracker used by the running load balancer.
var RingTelemetry = NewRingTelemetryTracker()

func (t *RingTelemetryTracker) getOrCreateLocked(ringID string, now time.Time) *ringTelemetryState {
	state, ok := t.rings[ringID]
	if !ok {
		state = newRingTelemetryState(now)
		t.rings[ringID] = state
	}
	return state
}

// EnsureRing registers a ring so it appears in snapshots even before its first request.
func (t *RingTelemetryTracker) EnsureRing(ringID string) {
	if ringID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.getOrCreateLocked(ringID, time.Now())
}

// StartRequest records the arrival of a request on ringID and returns a handle
// that must be passed to FinishRequest when the request completes.
// An optional per-function sloTarget duration may be supplied; when > 0, SLO mode is activated.
func (t *RingTelemetryTracker) StartRequest(ringID string, sloTarget ...time.Duration) RingRequestHandle {
	if ringID == "" {
		return RingRequestHandle{}
	}
	var slo time.Duration
	if len(sloTarget) > 0 && sloTarget[0] > 0 {
		slo = sloTarget[0]
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if slo > 0 {
		t.sloMode = true
	}
	now := time.Now()
	state := t.getOrCreateLocked(ringID, now)
	state.advanceIntegral(now, t.sloMode)

	t.nextSeq++
	seq := t.nextSeq
	state.inFlight[seq] = inFlightRequest{startedAt: now, sloTarget: slo}
	state.recentArrivals++

	return RingRequestHandle{
		RingID: ringID,
		SeqID:  seq,
	}
}

// FinishRequest marks a tracked request as completed and optionally counts it as rejected.
func (t *RingTelemetryTracker) FinishRequest(handle RingRequestHandle, rejected bool) {
	if handle.RingID == "" || handle.SeqID == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state, ok := t.rings[handle.RingID]
	if !ok {
		return
	}
	state.advanceIntegral(now, t.sloMode)
	req, exists := state.inFlight[handle.SeqID]
	delete(state.inFlight, handle.SeqID)
	if rejected && (!t.sloMode || (exists && req.sloTarget > 0)) {
		state.intervalRejections++
	}
}

// RecordInvocationStart records whether a completed invocation on ringID
// experienced a container cold start, contributing to interval_cold_start_rate.
func (t *RingTelemetryTracker) RecordInvocationStart(ringID string, coldStart bool) {
	if ringID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state := t.getOrCreateLocked(ringID, now)
	state.intervalInvocations++
	if coldStart {
		state.intervalColdStarts++
	}
}

// RecordRejection records a request rejected at LB admission (before reaching a backend node).
func (t *RingTelemetryTracker) RecordRejection(ringID string, sloTarget ...time.Duration) {
	if ringID == "" {
		return
	}
	var slo time.Duration
	if len(sloTarget) > 0 && sloTarget[0] > 0 {
		slo = sloTarget[0]
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if slo > 0 {
		t.sloMode = true
	}
	now := time.Now()
	state := t.getOrCreateLocked(ringID, now)
	state.advanceIntegral(now, t.sloMode)
	state.recentArrivals++
	if !t.sloMode || slo > 0 {
		state.intervalRejections++
	}
}

// SnapshotRing returns the current telemetry snapshot for ringID.
// If reset is true, interval accumulators are cleared for the next window.
func (t *RingTelemetryTracker) SnapshotRing(ringID string, reset bool) RingTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state, ok := t.rings[ringID]
	if !ok {
		return RingTelemetrySnapshot{RingID: ringID}
	}
	return state.snapshot(ringID, now, reset, t.sloMode)
}

// SnapshotAll returns telemetry snapshots for all tracked rings at a common timestamp.
func (t *RingTelemetryTracker) SnapshotAll(reset bool) ZoneTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	rings := make(map[string]RingTelemetrySnapshot, len(t.rings))
	for ringID, state := range t.rings {
		rings[ringID] = state.snapshot(ringID, now, reset, t.sloMode)
	}
	return ZoneTelemetrySnapshot{
		TimestampS: float64(now.UnixNano()) / 1e9,
		Rings:      rings,
	}
}

// Reset clears all tracked ring state. Intended for unit tests.
func (t *RingTelemetryTracker) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nextSeq = 0
	t.rings = make(map[string]*ringTelemetryState)
}

func telemetryProxySkipper(c echo.Context) bool {
	if c == nil {
		return false
	}
	return strings.HasPrefix(c.Request().URL.Path, telemetryPathPrefix)
}

// RegisterTelemetryRoutes mounts the LB ring telemetry snapshot endpoints.
func RegisterTelemetryRoutes(e *echo.Echo) {
	if e == nil {
		return
	}
	e.GET(TelemetryRingsPath, handleGetAllRingTelemetry)
	e.GET(TelemetryRingByID, handleGetRingTelemetry)
}

func parseResetQueryParam(c echo.Context) bool {
	val := strings.TrimSpace(c.QueryParam("reset"))
	return val == "true" || val == "1"
}

func handleGetAllRingTelemetry(c echo.Context) error {
	reset := parseResetQueryParam(c)
	return c.JSON(http.StatusOK, RingTelemetry.SnapshotAll(reset))
}

func handleGetRingTelemetry(c echo.Context) error {
	ringID := strings.TrimSpace(c.Param("ring"))
	if ringID == "" {
		return c.String(http.StatusBadRequest, "ring parameter is required")
	}
	reset := parseResetQueryParam(c)
	return c.JSON(http.StatusOK, RingTelemetry.SnapshotRing(ringID, reset))
}
