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
	RingID             string  `json:"ring_id"`
	RecentArrivals     int64   `json:"recent_arrivals"`
	BacklogCount       int64   `json:"backlog_count"`
	BacklogMaxAgeS     float64 `json:"backlog_max_age_s"`
	IntervalDelayReqS  float64 `json:"interval_delay_req_s"`
	IntervalRejections int64   `json:"interval_rejections"`
	WindowDurationS    float64 `json:"window_duration_s"`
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

type ringTelemetryState struct {
	windowStart        time.Time
	lastIntegralAt     time.Time
	recentArrivals     int64
	intervalRejections int64
	intervalDelayReqS  float64
	inFlight           map[uint64]time.Time
}

func newRingTelemetryState(now time.Time) *ringTelemetryState {
	return &ringTelemetryState{
		windowStart:    now,
		lastIntegralAt: now,
		inFlight:       make(map[uint64]time.Time),
	}
}

// advanceIntegral accumulates inFlight * dt into intervalDelayReqS up to now.
func (s *ringTelemetryState) advanceIntegral(now time.Time) {
	if !s.lastIntegralAt.IsZero() && now.After(s.lastIntegralAt) {
		dt := now.Sub(s.lastIntegralAt).Seconds()
		s.intervalDelayReqS += float64(len(s.inFlight)) * dt
	}
	s.lastIntegralAt = now
}

func (s *ringTelemetryState) snapshot(ringID string, now time.Time, reset bool) RingTelemetrySnapshot {
	s.advanceIntegral(now)

	var maxAgeS float64
	for _, startedAt := range s.inFlight {
		if now.After(startedAt) {
			if age := now.Sub(startedAt).Seconds(); age > maxAgeS {
				maxAgeS = age
			}
		}
	}

	windowDurationS := 0.0
	if !s.windowStart.IsZero() && now.After(s.windowStart) {
		windowDurationS = now.Sub(s.windowStart).Seconds()
	}

	snap := RingTelemetrySnapshot{
		RingID:             ringID,
		RecentArrivals:     s.recentArrivals,
		BacklogCount:       int64(len(s.inFlight)),
		BacklogMaxAgeS:     maxAgeS,
		IntervalDelayReqS:  s.intervalDelayReqS,
		IntervalRejections: s.intervalRejections,
		WindowDurationS:    windowDurationS,
	}

	if reset {
		// Reset interval accumulators for the next control window while keeping
		// still-pending requests intact in s.inFlight.
		s.recentArrivals = 0
		s.intervalRejections = 0
		s.intervalDelayReqS = 0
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
	rings   map[string]*ringTelemetryState
}

// NewRingTelemetryTracker creates a new per-ring telemetry tracker.
func NewRingTelemetryTracker() *RingTelemetryTracker {
	return &RingTelemetryTracker{
		rings: make(map[string]*ringTelemetryState),
	}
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
func (t *RingTelemetryTracker) StartRequest(ringID string) RingRequestHandle {
	if ringID == "" {
		return RingRequestHandle{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state := t.getOrCreateLocked(ringID, now)
	state.advanceIntegral(now)

	t.nextSeq++
	seq := t.nextSeq
	state.inFlight[seq] = now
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
	state.advanceIntegral(now)
	delete(state.inFlight, handle.SeqID)
	if rejected {
		state.intervalRejections++
	}
}

// RecordRejection records a request rejected at LB admission (before reaching a backend node).
func (t *RingTelemetryTracker) RecordRejection(ringID string) {
	if ringID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state := t.getOrCreateLocked(ringID, now)
	state.advanceIntegral(now)
	state.recentArrivals++
	state.intervalRejections++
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
	return state.snapshot(ringID, now, reset)
}

// SnapshotAll returns telemetry snapshots for all tracked rings at a common timestamp.
func (t *RingTelemetryTracker) SnapshotAll(reset bool) ZoneTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	rings := make(map[string]RingTelemetrySnapshot, len(t.rings))
	for ringID, state := range t.rings {
		rings[ringID] = state.snapshot(ringID, now, reset)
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
