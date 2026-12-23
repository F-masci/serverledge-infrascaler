package test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"google.golang.org/grpc"
)

func TestWakeOnDemandHolderNilSafeAndRegistration(t *testing.T) {
	var nilHolder *wake.Holder
	if nilHolder.IsWakeable("amd64") {
		t.Fatal("nil holder must not report any ring as wakeable")
	}
	if rings := nilHolder.CompatibleWakeRings(&function.Function{Name: "f"}); rings != nil {
		t.Fatalf("nil holder must return nil compatible rings, got %v", rings)
	}
	if nilHolder.HoldAndWake(context.Background(), "amd64") {
		t.Fatal("nil holder HoldAndWake must return false")
	}
	nilHolder.RegisterRing("amd64", "amd64", time.Second, nil)
	nilHolder.NotifyReady("amd64")

	holder := wake.NewHolder(2 * time.Second)
	holder.RegisterRing("", "amd64", time.Second, nil)
	if holder.IsWakeable("") {
		t.Fatal("empty ringID must not be registered")
	}

	// Ring using defaultHoldTimeout fallback, then updated with explicit timeout.
	holder.RegisterRing("edge-amd64", "amd64", 0, nil)
	if !holder.IsWakeable("edge-amd64") {
		t.Fatal("expected edge-amd64 to be wakeable via default timeout")
	}
	holder.RegisterRing("edge-amd64", "amd64", 500*time.Millisecond, nil)
	holder.RegisterRing("edge-arm64", "arm64", 500*time.Millisecond, nil)

	fn := &function.Function{
		Name:           "demo",
		SupportedArchs: []string{"amd64"},
		TagPattern:     "edge-*",
	}
	compat := holder.CompatibleWakeRings(fn)
	if len(compat) != 1 || compat[0] != "edge-amd64" {
		t.Fatalf("expected compatible rings [edge-amd64], got %v", compat)
	}

	// Zero-default holder ignores rings with <= 0 timeout.
	zeroHolder := wake.NewHolder(0)
	zeroHolder.RegisterRing("cold", "amd64", 0, nil)
	if zeroHolder.IsWakeable("cold") {
		t.Fatal("expected ring with 0 timeout and 0 default to be ignored")
	}
}

func TestWakeOnDemandHolderCoalescesWakeAndReleasesAllWaiters(t *testing.T) {
	holder := wake.NewHolder(2 * time.Second)
	var wakeCalls atomic.Int32
	wakeStarted := make(chan struct{}, 1)

	holder.RegisterRing("amd64", "amd64", 2*time.Second, func(_ context.Context, ringID string) error {
		if ringID != "amd64" {
			t.Errorf("unexpected ringID %q", ringID)
		}
		wakeCalls.Add(1)
		select {
		case wakeStarted <- struct{}{}:
		default:
		}
		return nil
	})

	const numWaiters = 4
	results := make(chan bool, numWaiters)
	var wg sync.WaitGroup
	for range numWaiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- holder.HoldAndWake(context.Background(), "amd64")
		}()
	}

	select {
	case <-wakeStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for waker to be invoked")
	}
	// Give all goroutines a moment to enter the select before NotifyReady.
	waitForPlatformCondition(t, "all wake waiters", time.Second, func() bool {
		return holder.Snapshot()["amd64"].Stats.Waiting == numWaiters
	})
	holder.NotifyReady("amd64")
	wg.Wait()
	close(results)

	for ok := range results {
		if !ok {
			t.Fatal("expected all held requests to be released with woken=true")
		}
	}
	stats := holder.Snapshot()["amd64"].Stats
	op, hold := stats.Durations()
	if stats.Waiting != 0 || stats.Ready != 1 || stats.Released != numWaiters || op.Count != 1 || hold.Count != numWaiters {
		t.Fatalf("incorrect coalesced wake accounting: %+v", stats)
	}
	if got := wakeCalls.Load(); got != 1 {
		t.Fatalf("expected concurrent holds to trigger wake exactly once, got %d", got)
	}
}

func TestWakeOnDemandHolderTimeoutCancelAndWakerFailureReset(t *testing.T) {
	holder := wake.NewHolder(80 * time.Millisecond)
	var attempts atomic.Int32
	secondAttempt := make(chan struct{}, 1)
	holder.RegisterRing("arm64", "arm64", 60*time.Millisecond, func(_ context.Context, _ string) error {
		if attempts.Add(1) == 1 {
			return errors.New("transient wake failure")
		}
		select {
		case secondAttempt <- struct{}{}:
		default:
		}
		return nil
	})

	// 1. First hold times out while waker fails -> waking flag must be reset.
	if holder.HoldAndWake(context.Background(), "arm64") {
		t.Fatal("expected HoldAndWake to return false on timeout")
	}
	// 2. Context cancellation before holdTimeout returns false promptly,
	//    and because waking flag was reset after the first failure, wake is re-triggered.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if holder.HoldAndWake(ctx, "arm64") {
		t.Fatal("expected HoldAndWake to return false when ctx is already canceled")
	}
	select {
	case <-secondAttempt:
	case <-time.After(time.Second):
		t.Fatalf("expected second hold to re-trigger wake after failure reset, got attempts=%d", attempts.Load())
	}
	s := holder.Snapshot()["arm64"].Stats
	if s.Triggered != 2 || s.Failed != 1 || s.Timeouts != 1 || s.Cancelled != 1 || s.Waiting != 0 {
		t.Fatalf("incorrect failed/cancelled wake accounting: %+v", s)
	}
	// Unregistered ring returns false immediately.
	if holder.HoldAndWake(context.Background(), "unknown") {
		t.Fatal("expected unregistered ring to return false")
	}
}

type fakeWakeGRPCServer struct {
	infrascalerv1.UnimplementedInfraControllerServiceServer
	outcome infrascalerv1.CommandOutcome
	reason  string
	calls   atomic.Int32
}

func (s *fakeWakeGRPCServer) WakeRing(_ context.Context, _ *infrascalerv1.WakeRingRequest) (*infrascalerv1.ScalingResult, error) {
	s.calls.Add(1)
	res := &infrascalerv1.ScalingResult{Outcome: s.outcome}
	if s.reason != "" {
		res.Reason = &s.reason
	}
	return res, nil
}

func TestNewGRPCRingWakerSuccessAndRejection(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakeWakeGRPCServer{outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED}
	infrascalerv1.RegisterInfraControllerServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	waker := wake.NewGRPCWaker(lis.Addr().String())
	if err := waker(context.Background(), "amd64"); err != nil {
		t.Fatalf("expected WakeRing ACCEPTED to succeed, got %v", err)
	}
	if fake.calls.Load() != 1 {
		t.Fatalf("expected 1 WakeRing RPC, got %d", fake.calls.Load())
	}

	fake.outcome = infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED
	fake.reason = "quota_exhausted"
	if err := waker(context.Background(), "amd64"); err == nil {
		t.Fatal("expected WakeRing REJECTED to return error")
	}
}
