package wake

import (
	"context"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

// RingWaker triggers an asynchronous wake-on-demand scale-out(1) for a 0-node ring.
type RingWaker func(ctx context.Context, ringID string) error

type wakeRingEntry struct {
	arch        string
	holdTimeout time.Duration
	waker       RingWaker
	waking      bool
	readyCh     chan struct{}
}

// Holder buffers incoming requests targeting a 0-node ring until a node
// becomes READY (NotifyReady) or the ring's holdTimeout expires.
type Holder struct {
	defaultHoldTimeout time.Duration

	mu        sync.Mutex
	rings     map[string]*wakeRingEntry
	ringOrder []string
}

// NewHolder creates a Request Holding + Wake-on-Demand coordinator.
// defaultHoldTimeout is used as fallback when a ring does not advertise its own timeout.
func NewHolder(defaultHoldTimeout time.Duration) *Holder {
	return &Holder{
		defaultHoldTimeout: defaultHoldTimeout,
		rings:              make(map[string]*wakeRingEntry),
	}
}

// isEnabled reports whether the holder is initialized (non-nil).
func (h *Holder) isEnabled() bool {
	return h != nil
}

// RegisterRing registers a ring as eligible for wake-on-demand with its own holdTimeout
// (falling back to defaultHoldTimeout if holdTimeout <= 0).
func (h *Holder) RegisterRing(ringID, arch string, holdTimeout time.Duration, waker RingWaker) {
	if !h.isEnabled() || ringID == "" {
		return
	}
	if holdTimeout <= 0 {
		holdTimeout = h.defaultHoldTimeout
	}
	if holdTimeout <= 0 {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.rings[ringID]; ok {
		existing.arch = arch
		existing.holdTimeout = holdTimeout
		existing.waker = waker
		return
	}

	h.rings[ringID] = &wakeRingEntry{
		arch:        arch,
		holdTimeout: holdTimeout,
		waker:       waker,
		readyCh:     make(chan struct{}),
	}
	h.ringOrder = append(h.ringOrder, ringID)
}

// IsWakeable reports whether ringID is registered for scale-to-zero request holding.
func (h *Holder) IsWakeable(ringID string) bool {
	if !h.isEnabled() || ringID == "" {
		return false
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.rings[ringID]
	return ok && entry != nil && entry.holdTimeout > 0
}

// CompatibleWakeRings returns all wakeable rings compatible with fun's arch and tag_pattern.
func (h *Holder) CompatibleWakeRings(fun *function.Function) []string {
	if !h.isEnabled() || fun == nil {
		return nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	pattern := fun.TagPattern
	compatible := make([]string, 0, len(h.ringOrder))
	for _, ringID := range h.ringOrder {
		entry := h.rings[ringID]
		if entry == nil || entry.holdTimeout <= 0 {
			continue
		}
		if entry.arch != "" && !fun.SupportsArch(entry.arch) {
			continue
		}
		if !mab.MachineTagMatchesRequirement(ringID, pattern) {
			continue
		}

		compatible = append(compatible, ringID)
	}

	return compatible
}

// HoldAndWake triggers wake-on-demand (at most once per idle ring) and blocks until
// NotifyReady(ringID) is called, the ring's holdTimeout expires, or ctx is canceled.
// Returns true if a node became ready before timeout.
func (h *Holder) HoldAndWake(ctx context.Context, ringID string) bool {
	if !h.isEnabled() {
		return false
	}

	h.mu.Lock()

	entry, ok := h.rings[ringID]
	if !ok || entry == nil || entry.holdTimeout <= 0 {
		h.mu.Unlock()
		return false
	}

	holdTimeout := entry.holdTimeout
	readyCh := entry.readyCh

	// Determine if we should trigger a wake-on-demand call.
	//
	// We only want to trigger a wake if:
	// 1. The ring is not already waking (entry.waking == false)
	// 2. There is a waker function defined (entry.waker != nil)
	//
	// If both conditions are met, we set entry.waking = true to prevent
	// multiple concurrent wake calls for the same ring.
	shouldWake := !entry.waking && entry.waker != nil
	waker := entry.waker
	if shouldWake {
		entry.waking = true
	}

	h.mu.Unlock()

	if shouldWake {
		go h.triggerWake(ringID, holdTimeout, waker)
	}

	timer := time.NewTimer(holdTimeout)
	defer timer.Stop()

	select {
	case <-readyCh:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

// triggerWake invokes waker with a bounded timeout and resets the waking flag on failure.
func (h *Holder) triggerWake(ringID string, holdTimeout time.Duration, waker RingWaker) {
	wakeCtx, cancel := context.WithTimeout(context.Background(), holdTimeout)
	defer cancel()

	lbstats.Counters.WakeTriggered.Add(1)
	logging.L().Info("wake-on-demand triggered", "ring", ringID, "hold_timeout", holdTimeout)
	if err := waker(wakeCtx, ringID); err != nil {
		logging.L().Warn("wake-on-demand trigger failed", "ring", ringID, "err", err)
		h.mu.Lock()
		if e, exists := h.rings[ringID]; exists {
			e.waking = false
		}
		h.mu.Unlock()
	}
}

// NotifyReady wakes all goroutines currently held for ringID.
func (h *Holder) NotifyReady(ringID string) {
	if !h.isEnabled() {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.rings[ringID]
	if !ok {
		return
	}

	close(entry.readyCh)
	entry.readyCh = make(chan struct{})
	entry.waking = false
}

// Enabled includes registered rings that have never had a running worker.
func (h *Holder) Enabled() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.rings) > 0
}
