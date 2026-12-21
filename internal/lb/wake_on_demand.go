package lb

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

// WakeOnDemandHolder buffers incoming requests targeting a 0-node ring until a node
// becomes READY (NotifyReady) or the ring's holdTimeout expires.
type WakeOnDemandHolder struct {
	defaultHoldTimeout time.Duration

	mu        sync.Mutex
	rings     map[string]*wakeRingEntry
	ringOrder []string
}

// NewWakeOnDemandHolder creates a Request Holding + Wake-on-Demand coordinator.
// defaultHoldTimeout is used as fallback when a ring does not advertise its own timeout.
func NewWakeOnDemandHolder(defaultHoldTimeout time.Duration) *WakeOnDemandHolder {
	return &WakeOnDemandHolder{
		defaultHoldTimeout: defaultHoldTimeout,
		rings:              make(map[string]*wakeRingEntry),
	}
}

// isEnabled reports whether the holder is initialized (non-nil).
func (h *WakeOnDemandHolder) isEnabled() bool {
	return h != nil
}

// RegisterRing registers a ring as eligible for wake-on-demand with its own holdTimeout
// (falling back to defaultHoldTimeout if holdTimeout <= 0).
func (h *WakeOnDemandHolder) RegisterRing(ringID, arch string, holdTimeout time.Duration, waker RingWaker) {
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
func (h *WakeOnDemandHolder) IsWakeable(ringID string) bool {
	if !h.isEnabled() || ringID == "" {
		return false
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.rings[ringID]
	return ok && entry != nil && entry.holdTimeout > 0
}

// CompatibleWakeRings returns all wakeable rings compatible with fun's arch and tag_pattern.
func (h *WakeOnDemandHolder) CompatibleWakeRings(fun *function.Function) []string {
	if !h.isEnabled() || fun == nil {
		return nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	pattern := getFunctionTagPattern(fun)
	compatible := make([]string, 0, len(h.ringOrder))
	for _, ringID := range h.ringOrder {
		entry := h.rings[ringID]
		if entry == nil || entry.holdTimeout <= 0 {
			continue
		}
		if entry.arch != "" && !fun.SupportsArch(entry.arch) {
			continue
		}
		if !matchesPattern(ringID, pattern) {
			continue
		}

		compatible = append(compatible, ringID)
	}

	return compatible
}

// HoldAndWake triggers wake-on-demand (at most once per idle ring) and blocks until
// NotifyReady(ringID) is called, the ring's holdTimeout expires, or ctx is canceled.
// Returns true if a node became ready before timeout.
func (h *WakeOnDemandHolder) HoldAndWake(ctx context.Context, ringID string) bool {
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
func (h *WakeOnDemandHolder) triggerWake(ringID string, holdTimeout time.Duration, waker RingWaker) {
	wakeCtx, cancel := context.WithTimeout(context.Background(), holdTimeout)
	defer cancel()

	lbCounters.wakeTriggered.Add(1)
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
func (h *WakeOnDemandHolder) NotifyReady(ringID string) {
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

// NewGRPCRingWaker builds a RingWaker that calls the dedicated WakeRing RPC on the ring's InfraController.
func NewGRPCRingWaker(grpcAddr string) RingWaker {
	return func(ctx context.Context, ringID string) error {
		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("dial infracontroller %s: %w", grpcAddr, err)
		}
		defer func() { _ = conn.Close() }()

		client := infrascalerv1.NewInfraControllerServiceClient(conn)
		res, err := client.WakeRing(ctx, &infrascalerv1.WakeRingRequest{RingId: ringID})
		if err != nil {
			return err
		}

		if res.Outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED ||
			res.Outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED {
			return fmt.Errorf("infracontroller rejected wake-on-demand: %s (%s)", res.Outcome, res.GetReason())
		}

		return nil
	}
}
