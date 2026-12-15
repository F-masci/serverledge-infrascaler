package lb

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
)

const (
	TelemetryRingsPath  = "/telemetry/rings"
	TelemetryRingByID   = "/telemetry/rings/:ring"
	telemetryHandleKey  = "serverledge.telemetry_handle"
	telemetryPathPrefix = "/telemetry/"
)

// RingTelemetrySnapshot captures the traffic metrics of a single ring over the
// current observation window (matching the traffic fields of RingObservation).
type RingTelemetrySnapshot struct {
	RingID                string  `json:"ring_id"`
	RecentArrivals        int64   `json:"recent_arrivals"`
	BacklogCount          int64   `json:"backlog_count"`
	IntervalResponseTimeS float64 `json:"interval_response_time_s"`
	IntervalRejections    int64   `json:"interval_rejections"`
	IntervalColdStartRate float64 `json:"interval_cold_start_rate"`
	MABSelectedShare      float64 `json:"mab_selected_share"`
	MABFallbackRate       float64 `json:"mab_fallback_rate"`
	MABFallbackInRate     float64 `json:"mab_fallback_in_rate"`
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

type ringTelemetryState struct {
	windowStart           time.Time
	lastResetAt           time.Time
	recentArrivals        int64
	intervalRejections    int64
	intervalResponseTimeS float64
	intervalInvocations   int64
	intervalColdStarts    int64
	mabSelections         int64
	lastMABSelections     int64
	mabFallbacksOut       int64
	mabFallbacksIn        int64
	mabExecuted           int64
	inFlight              map[uint64]struct{}
}

func newRingTelemetryState(now time.Time) *ringTelemetryState {
	return &ringTelemetryState{
		windowStart: now,
		inFlight:    make(map[uint64]struct{}),
	}
}

func (s *ringTelemetryState) snapshot(ringID string, now time.Time, reset bool) RingTelemetrySnapshot {
	windowDurationS := 0.0
	if !s.windowStart.IsZero() && now.After(s.windowStart) {
		windowDurationS = now.Sub(s.windowStart).Seconds()
	}

	coldStartRate := 0.0
	if s.intervalInvocations > 0 {
		coldStartRate = float64(s.intervalColdStarts) / float64(s.intervalInvocations)
	}
	mabFallbackRate := 0.0
	if s.mabSelections > 0 {
		mabFallbackRate = float64(s.mabFallbacksOut) / float64(s.mabSelections)
	}
	mabFallbackInRate := 0.0
	if s.mabExecuted > 0 {
		mabFallbackInRate = float64(s.mabFallbacksIn) / float64(s.mabExecuted)
	}

	snap := RingTelemetrySnapshot{
		RingID:                ringID,
		RecentArrivals:        s.recentArrivals,
		BacklogCount:          int64(len(s.inFlight)),
		IntervalResponseTimeS: s.intervalResponseTimeS,
		IntervalRejections:    s.intervalRejections,
		IntervalColdStartRate: coldStartRate,
		MABFallbackRate:       mabFallbackRate,
		MABFallbackInRate:     mabFallbackInRate,
		WindowDurationS:       windowDurationS,
	}

	if reset {
		// Reset interval accumulators for the next control window while keeping
		// still-pending requests intact in s.inFlight.
		s.lastMABSelections = s.mabSelections
		s.lastResetAt = now
		s.recentArrivals = 0
		s.intervalRejections = 0
		s.intervalResponseTimeS = 0
		s.intervalInvocations = 0
		s.intervalColdStarts = 0
		s.mabSelections = 0
		s.mabFallbacksOut = 0
		s.mabFallbacksIn = 0
		s.mabExecuted = 0
		s.windowStart = now
	}

	return snap
}

// RingTelemetryTracker maintains per-ring arrivals, in-flight backlog,
// observed completion latency costs, cold-start rate, and rejections for the load balancer.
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

	t.nextSeq++
	seq := t.nextSeq
	state.inFlight[seq] = struct{}{}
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

	state, ok := t.rings[handle.RingID]
	if !ok {
		return
	}
	delete(state.inFlight, handle.SeqID)
	if rejected {
		state.intervalRejections++
	}
}

// RecordCompletion records a successfully completed invocation on ringID, updating
// cold-start rate and accumulating its observed completion latency cost (in seconds).
func (t *RingTelemetryTracker) RecordCompletion(ringID string, coldStart bool, latencyCostS float64) {
	if ringID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	state := t.getOrCreateLocked(ringID, time.Now())
	state.intervalInvocations++
	if coldStart {
		state.intervalColdStarts++
	}
	if latencyCostS > 0 {
		state.intervalResponseTimeS += latencyCostS
	}
}

// RecordRejection records a request rejected at LB admission (before reaching a backend node).
func (t *RingTelemetryTracker) RecordRejection(ringID string) {
	if ringID == "" {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	state := t.getOrCreateLocked(ringID, time.Now())
	state.recentArrivals++
	state.intervalRejections++
}

// RecordMABSelection records a primary MAB selection on selectedRing and its routing outcome.
func (t *RingTelemetryTracker) RecordMABSelection(selectedRing, executedRing string) {
	if selectedRing == "" {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	selected := t.getOrCreateLocked(selectedRing, now)
	selected.mabSelections++

	if executedRing == "" {
		selected.mabFallbacksOut++
		return
	}

	// If the executed ring is different from the selected ring, count it as a fallback.
	if executedRing != selectedRing {
		selected.mabFallbacksOut++
		executed := t.getOrCreateLocked(executedRing, now)
		executed.mabFallbacksIn++
		executed.mabExecuted++
		return
	}

	selected.mabExecuted++
}

func (t *RingTelemetryTracker) mabSelectedShareLocked(ringID string, selections int64, now time.Time) float64 {
	var total int64
	for id, other := range t.rings {
		if id == ringID || other.mabSelections > 0 {
			total += other.mabSelections
		} else if !other.lastResetAt.IsZero() && now.Sub(other.lastResetAt) < time.Second {
			// Sibling ring was just reset in the same ZoneController observation tick.
			total += other.lastMABSelections
		}
	}
	if total <= 0 {
		return 0.0
	}
	return float64(selections) / float64(total)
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
	share := t.mabSelectedShareLocked(ringID, state.mabSelections, now)
	snap := state.snapshot(ringID, now, reset)
	snap.MABSelectedShare = share
	return snap
}

// SnapshotAll returns telemetry snapshots for all tracked rings at a common timestamp.
func (t *RingTelemetryTracker) SnapshotAll(reset bool) ZoneTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	var totalSelections int64
	for _, state := range t.rings {
		totalSelections += state.mabSelections
	}
	rings := make(map[string]RingTelemetrySnapshot, len(t.rings))
	for ringID, state := range t.rings {
		selections := state.mabSelections
		snap := state.snapshot(ringID, now, reset)
		if totalSelections > 0 {
			snap.MABSelectedShare = float64(selections) / float64(totalSelections)
		}
		rings[ringID] = snap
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
