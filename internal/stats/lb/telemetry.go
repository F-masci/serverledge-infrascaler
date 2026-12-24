package lb

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/lithammer/shortuuid"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
)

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

func (s *ringTelemetryState) snapshot(ringID string, now time.Time, reset bool) lbtelemetry.RingTelemetrySnapshot {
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

	snap := lbtelemetry.RingTelemetrySnapshot{
		RingID:         ringID,
		RecentArrivals: s.recentArrivals,
		BacklogCount:   int64(len(s.inFlight)),
		// This wire field accumulates latency penalties, not raw response times.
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
	UnassignedRejections atomic.Int64
	mu                   sync.Mutex
	nextSeq              uint64
	rings                map[string]*ringTelemetryState
}

// NewRingTelemetryTracker creates a new per-ring telemetry tracker.
func NewRingTelemetryTracker() *RingTelemetryTracker {
	return &RingTelemetryTracker{
		rings: make(map[string]*ringTelemetryState),
	}
}

// InstanceID identifies the same LB process in monitoring and scaling snapshots.
var InstanceID = shortuuid.New()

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

// Transfer moves a held request to a fallback ring without counting a second arrival.
func (t *RingTelemetryTracker) Transfer(handle RingRequestHandle, tag string) RingRequestHandle {
	t.mu.Lock()
	defer t.mu.Unlock()
	source := t.rings[handle.RingID]
	if source == nil {
		return RingRequestHandle{}
	}
	if _, ok := source.inFlight[handle.SeqID]; !ok {
		return RingRequestHandle{}
	}
	delete(source.inFlight, handle.SeqID)
	t.getOrCreateLocked(tag, time.Now()).inFlight[handle.SeqID] = struct{}{}
	handle.RingID = tag
	return handle
}

// FinishRequest closes the handle and records its terminal outcome in the same window.
// Async acknowledgements and missing execution reports have no observed cold-start sample.
func (t *RingTelemetryTracker) FinishRequest(handle RingRequestHandle, result Result, penalty float64) {
	if handle.SeqID == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	state := t.rings[handle.RingID]
	if state == nil {
		return
	}
	if _, pending := state.inFlight[handle.SeqID]; !pending {
		return
	}
	delete(state.inFlight, handle.SeqID)
	switch result {
	case Rejected, Failed:
		state.intervalRejections++
	case Cold, Warm:
		state.intervalInvocations++
		if result == Cold {
			state.intervalColdStarts++
		}
		state.intervalResponseTimeS += max(0, penalty)
	}
}

// RecordRejection records a request rejected at LB admission (before reaching a backend node).
func (t *RingTelemetryTracker) RecordRejection(ringID string) {
	if ringID == "" {
		t.UnassignedRejections.Add(1)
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
func (t *RingTelemetryTracker) SnapshotRing(ringID string, reset bool) lbtelemetry.RingTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	state, ok := t.rings[ringID]
	if !ok {
		return lbtelemetry.RingTelemetrySnapshot{RingID: ringID}
	}
	share := t.mabSelectedShareLocked(ringID, state.mabSelections, now)
	snap := state.snapshot(ringID, now, reset)
	snap.MABSelectedShare = share
	return snap
}

// SnapshotAll returns telemetry snapshots for all tracked rings at a common timestamp.
func (t *RingTelemetryTracker) SnapshotAll(reset bool) lbtelemetry.ZoneTelemetrySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	var totalSelections int64
	for _, state := range t.rings {
		totalSelections += state.mabSelections
	}
	rings := make(map[string]lbtelemetry.RingTelemetrySnapshot, len(t.rings))
	for ringID, state := range t.rings {
		selections := state.mabSelections
		snap := state.snapshot(ringID, now, reset)
		if totalSelections > 0 {
			snap.MABSelectedShare = float64(selections) / float64(totalSelections)
		}
		rings[ringID] = snap
	}
	return lbtelemetry.ZoneTelemetrySnapshot{
		TimestampS: float64(now.UnixNano()) / 1e9,
		Rings:      rings,
	}
}

// Reset discards all tracked rings, including in-flight requests.
func (t *RingTelemetryTracker) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.UnassignedRejections.Store(0)
	t.nextSeq = 0
	t.rings = make(map[string]*ringTelemetryState)
}
