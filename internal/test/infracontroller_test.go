package test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/infracontroller"
	icapi "github.com/serverledge-faas/serverledge/internal/infracontroller/api/monitoring"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	"github.com/serverledge-faas/serverledge/internal/peer"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
	"github.com/serverledge-faas/serverledge/internal/ui"

	"github.com/serverledge-faas/serverledge/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// fakeNodeProvider is an in-memory NodeProvider recording provision and terminate calls.
type fakeNodeProvider struct {
	mu          sync.Mutex
	provisioned []provider.ProvisionSpec
	terminated  []provider.NodeRef
	onProvision func(spec provider.ProvisionSpec) (provider.NodeRef, error)
	onTerminate func(ref provider.NodeRef) error
}

// ProvisionNode records the request and delegates to onProvision if configured.
func (p *fakeNodeProvider) ProvisionNode(_ context.Context, spec provider.ProvisionSpec) (provider.NodeRef, error) {
	p.mu.Lock()
	p.provisioned = append(p.provisioned, spec)
	fn := p.onProvision
	p.mu.Unlock()

	if fn != nil {
		return fn(spec)
	}
	return provider.NodeRef{NodeName: spec.NodeName, ProviderID: "prov-" + spec.NodeName}, nil
}

// TerminateNode records the termination call and delegates to onTerminate if configured.
func (p *fakeNodeProvider) TerminateNode(_ context.Context, ref provider.NodeRef) error {
	p.mu.Lock()
	p.terminated = append(p.terminated, ref)
	fn := p.onTerminate
	p.mu.Unlock()

	if fn != nil {
		return fn(ref)
	}
	return nil
}

// ProvisionCount returns how many times ProvisionNode has been invoked.
func (p *fakeNodeProvider) ProvisionCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.provisioned)
}

// TerminatedNames returns the list of node names passed to TerminateNode.
func (p *fakeNodeProvider) TerminatedNames() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.terminated))
	for i, r := range p.terminated {
		out[i] = r.NodeName
	}
	return out
}

// deleteEtcdTestKey removes a single key from etcd on a best-effort basis.
func deleteEtcdTestKey(key string) {
	client, err := utils.GetEtcdClient()
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = client.Delete(ctx, key)
}

// startTestInfraGRPCServer spins up a real gRPC server over a local ephemeral TCP port
// and returns a connected InfraControllerServiceClient with automatic cleanup.
func startTestInfraGRPCServer(t *testing.T, ctrl *infracontroller.Controller) infrascalerv1.InfraControllerServiceClient {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	infracontroller.RegisterGRPCService(srv, ctrl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.GracefulStop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial test gRPC server: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return infrascalerv1.NewInfraControllerServiceClient(conn)
}

// waitForInfraCommandOutcome polls GetCommandStatus until the command reaches want or times out.
func waitForInfraCommandOutcome(t *testing.T, client infrascalerv1.InfraControllerServiceClient, commandID string, want infrascalerv1.CommandOutcome, timeout time.Duration) *infrascalerv1.ScalingResult {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		res, err := client.GetCommandStatus(context.Background(), &infrascalerv1.GetCommandStatusRequest{CommandId: commandID})
		if err == nil && res.Outcome == want {
			return res
		}
		time.Sleep(15 * time.Millisecond)
	}
	res, err := client.GetCommandStatus(context.Background(), &infrascalerv1.GetCommandStatusRequest{CommandId: commandID})
	t.Fatalf("timed out waiting for command %s to reach %v (last=%v, err=%v)", commandID, want, res, err)
	return nil
}

// TestInfraControllerScaleOutIdempotencyAndQuota verifies scale-out reservation,
// command_id deduplication on retries, quota rejection, and etcd-backed promotion to READY.
func TestInfraControllerScaleOutIdempotencyAndQuota(t *testing.T) {
	area := fmt.Sprintf("IC-OUT-%d", time.Now().UnixNano())
	publishTestPeer(t, area, "node-initial", "arm64", "arm64", "127.0.0.1:19001", 0)

	releaseBoot := make(chan struct{})
	prov := &fakeNodeProvider{
		onProvision: func(spec provider.ProvisionSpec) (provider.NodeRef, error) {
			go func() {
				<-releaseBoot
				publishTestPeer(t, spec.Area, spec.NodeName, spec.RingID, spec.Arch, "127.0.0.1:19002", 0)
			}()
			return provider.NodeRef{NodeName: spec.NodeName, ProviderID: "ctr-" + spec.NodeName}, nil
		},
	}

	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:                area,
		RingID:              "arm64",
		Arch:                "arm64",
		MinNodes:            1,
		MaxNodes:            2,
		CommandHistoryLimit: 2,
		BootTimeout:         2 * time.Second,
		DrainPollInterval:   15 * time.Millisecond,
	}, prov)
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	t.Cleanup(ctrl.Close)

	if err := ctrl.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}

	client := startTestInfraGRPCServer(t, ctrl)

	// First scale-out should be accepted and immediately reserve the last quota slot.
	cmd1 := &infrascalerv1.ScalingCommand{
		CommandId:  "ROME-cmd-1",
		DecisionId: 1,
		RingId:     "arm64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	}
	res1, err := client.ExecuteScalingCommand(context.Background(), cmd1)
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(cmd1) failed: %v", err)
	}
	if res1.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED for cmd1, got %v", res1.Outcome)
	}

	// Retrying the exact same command_id must be idempotent and never trigger a second provision.
	retryRes, err := client.ExecuteScalingCommand(context.Background(), cmd1)
	if err != nil {
		t.Fatalf("retry ExecuteScalingCommand(cmd1) failed: %v", err)
	}
	if retryRes.GetNodeName() != res1.GetNodeName() {
		t.Fatalf("expected idempotent node_name %q, got %q", res1.GetNodeName(), retryRes.GetNodeName())
	}

	// Quota is now exhausted (1 ready + 1 provisioning == max 2), so a new scale-out must be REJECTED.
	cmd2 := &infrascalerv1.ScalingCommand{
		CommandId:  "ROME-cmd-2",
		DecisionId: 2,
		RingId:     "arm64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	}
	res2, err := client.ExecuteScalingCommand(context.Background(), cmd2)
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(cmd2) failed: %v", err)
	}
	if res2.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED when quota exhausted, got %v", res2.Outcome)
	}

	// ObserveRing while provisioning must show 1 ready, 1 provisioning, 0 quota.
	obsMid, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "arm64"})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obsMid.ReadyNodes != 1 || obsMid.ProvisioningNodes != 1 || obsMid.RemainingQuota != 0 || obsMid.CanScaleOut {
		t.Fatalf("unexpected mid-boot observation: ready=%d prov=%d quota=%d canOut=%v",
			obsMid.ReadyNodes, obsMid.ProvisioningNodes, obsMid.RemainingQuota, obsMid.CanScaleOut)
	}

	// Terminal receipt eviction must preserve the running scale-out.
	for i := 0; i < 6; i++ {
		if _, err := ctrl.ExecuteCommand(context.Background(), &infrascalerv1.ScalingCommand{CommandId: fmt.Sprintf("hold-%d", i), Action: infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD}); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := ctrl.GetCommandStatus("hold-0"); ok {
		t.Fatal("old HOLD still retained")
	}
	if _, ok := ctrl.GetCommandStatus(cmd1.CommandId); !ok {
		t.Fatal("active receipt evicted")
	}
	if s := ctrl.Stats(); s.Receipts != 3 || len(s.Active) != 1 || len(s.Recent) != 5 || s.Recent[0].ID != "hold-5" || s.Duplicates != 1 {
		t.Fatalf("unexpected receipts %d, active %d, recent %+v", s.Receipts, len(s.Active), s.Recent)
	}

	// Allow the new node to register in etcd and verify cmd1 reaches COMPLETED.
	close(releaseBoot)
	doneRes := waitForInfraCommandOutcome(t, client, "ROME-cmd-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 2*time.Second)
	if doneRes.GetScheduled() != 1 || doneRes.GetSucceeded() != 1 || doneRes.GetFailed() != 0 {
		t.Fatalf("unexpected batch counts: %v", doneRes)
	}
	if doneRes.CompletedAtS == nil || *doneRes.CompletedAtS <= 0 {
		t.Fatalf("expected completed_at_s to be set, got %+v", doneRes)
	}
	if prov.ProvisionCount() != 1 {
		t.Fatalf("expected exactly 1 ProvisionNode call despite retry, got %d", prov.ProvisionCount())
	}

	obsAfter, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "arm64"})
	if err != nil {
		t.Fatalf("ObserveRing after boot failed: %v", err)
	}
	stale, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "stale", RingId: "arm64", Action: infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
		CheckStateVersion: true, StateVersion: obsMid.StateVersion,
	})
	if err != nil || stale.GetReason() != "stale state version" {
		t.Fatalf("expected stale rejection: %v %v", stale, err)
	}
	if obsAfter.ReadyNodes != 2 || obsAfter.ProvisioningNodes != 0 || obsAfter.RemainingQuota != 0 {
		t.Fatalf("unexpected post-boot observation: ready=%d prov=%d quota=%d",
			obsAfter.ReadyNodes, obsAfter.ProvisioningNodes, obsAfter.RemainingQuota)
	}
}

// TestInfraControllerScaleInDeterministicSelectionAndDrain verifies ObserveRing (etcd + nodes + LB telemetry + energy),
// deterministic lowest-load node selection, HTTP graceful drain polling, termination, and min_nodes enforcement.
func TestInfraControllerScaleInDeterministicSelectionAndDrain(t *testing.T) {
	area := fmt.Sprintf("IC-IN-%d", time.Now().UnixNano())

	// Fake node A: heavily loaded (2 in-flight, 80% CPU).
	nodeA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			_ = json.NewEncoder(w).Encode(peer.WorkerStatus{
				TotalCPU:         4.0,
				UsedCPU:          3.2,
				TotalMemory:      1024,
				AvailableMemory:  256,
				InFlightRequests: 2,
			})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(nodeA.Close)

	// Fake node B: lightly loaded (0 in-flight, 10% CPU) with simulated 2-poll drain sequence.
	var drainPostCalled atomic.Bool
	var drainPolls atomic.Int32
	nodeB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_ = json.NewEncoder(w).Encode(peer.WorkerStatus{
				TotalCPU:         4.0,
				UsedCPU:          0.4,
				TotalMemory:      1024,
				AvailableMemory:  900,
				InFlightRequests: 0,
			})
		case "/drain":
			if r.Method == http.MethodPost {
				drainPostCalled.Store(true)
				// Report 1 residual request initially so the controller exercises GET /drain polling.
				_ = json.NewEncoder(w).Encode(api.DrainResponse{
					Draining:         true,
					Deregistered:     true,
					InFlightRequests: 1,
					Drained:          false,
				})
				return
			}
			// On GET /drain, keep 1 request in flight on poll 1 and report drained on poll 2.
			n := drainPolls.Add(1)
			remaining := int64(1)
			if n >= 2 {
				remaining = 0
			}
			_ = json.NewEncoder(w).Encode(api.DrainResponse{
				Draining:         true,
				Deregistered:     true,
				InFlightRequests: remaining,
				Drained:          remaining == 0,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(nodeB.Close)

	// Fake Load Balancer serving /telemetry/rings/amd64.
	var lbResetSeen atomic.Bool
	fakeLB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("reset") == "true" {
			lbResetSeen.Store(true)
		}
		_ = json.NewEncoder(w).Encode(lbtelemetry.RingTelemetrySnapshot{
			RingID:                "amd64",
			RecentArrivals:        15,
			BacklogCount:          2,
			IntervalResponseTimeS: 4.5,
			IntervalRejections:    1,
			IntervalColdStartRate: 0.25,
		})
	}))
	t.Cleanup(fakeLB.Close)

	publishTestPeer(t, area, "node-a", "amd64", "amd64", strings.TrimPrefix(nodeA.URL, "http://"), 0)
	nodeBKey := publishTestPeer(t, area, "node-b", "amd64", "amd64", strings.TrimPrefix(nodeB.URL, "http://"), 0)

	prov := &fakeNodeProvider{
		onTerminate: func(ref provider.NodeRef) error {
			if ref.NodeName == "node-b" {
				deleteEtcdTestKey(nodeBKey)
			}
			return nil
		},
	}

	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:              area,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          1,
		MaxNodes:          3,
		DrainTimeout:      2 * time.Second,
		DrainPollInterval: 15 * time.Millisecond,
		LBBaseURL:         fakeLB.URL,
		PowerTracker: power.NewTracker(power.LinearFactory(power.Profile{
			IdleWatts:  20,
			BusyWatts:  80,
			BootWatts:  50,
			DrainWatts: 25,
		})),
		CostTracker: cost.NewTracker(cost.HourlyFactory(cost.Profile{CostPerNodeHour: 0.1})),
	}, prov)
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	t.Cleanup(ctrl.Close)

	if err := ctrl.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}

	client := startTestInfraGRPCServer(t, ctrl)

	// Let a brief time elapse so energy integration accumulates > 0 kWh.
	time.Sleep(25 * time.Millisecond)

	// ObserveRing populates node utilization (needed for lowest-load selection) and fetches LB telemetry.
	obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{
		RingId:        "amd64",
		ResetInterval: true, ObservationId: "interval-1",
	})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obs.GetMaxScaleInCount() != 1 || obs.GetMaxScaleOutCount() != 1 || !obs.GetQuality().GetTrafficOk() {
		t.Fatalf("unexpected ring limits or quality: %v", obs)
	}
	again, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64", ResetInterval: true, ObservationId: "interval-1"})
	if err != nil || again.TimestampS != obs.TimestampS {
		t.Fatalf("reset was repeated: %v %v", again, err)
	}
	if !lbResetSeen.Load() {
		t.Fatal("expected ObserveRing(reset_interval=true) to pass reset=true to LB telemetry")
	}
	if obs.RecentArrivals != 15 || obs.BacklogCount != 2 || obs.IntervalRejections != 1 {
		t.Fatalf("unexpected LB traffic fields in RingObservation: %+v", obs)
	}
	if obs.IntervalEnergyKwh <= 0 || obs.IntervalAllocationCost <= 0 {
		t.Fatalf("expected positive energy and allocation cost, got energy=%g alloc=%g", obs.IntervalEnergyKwh, obs.IntervalAllocationCost)
	}
	if !obs.CanScaleIn || !obs.CanScaleOut {
		t.Fatalf("expected both scale-in and scale-out admissible with 2/3 nodes, got out=%v in=%v", obs.CanScaleOut, obs.CanScaleIn)
	}

	// Issue SCALE_IN: must deterministically select node-b (0 in-flight vs 2 in-flight on node-a).
	res, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "ROME-in-1",
		DecisionId: 10,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	})
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(SCALE_IN) failed: %v", err)
	}
	if res.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED for SCALE_IN, got %v", res.Outcome)
	}
	if res.GetNodeName() != "node-b" {
		t.Fatalf("expected lowest-load candidate node-b, got %q", res.GetNodeName())
	}

	waitForInfraCommandOutcome(t, client, "ROME-in-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 2*time.Second)

	if !drainPostCalled.Load() {
		t.Fatal("expected POST /drain to be called on node-b")
	}
	if drainPolls.Load() < 2 {
		t.Fatalf("expected GET /drain polling until Drained=true, got %d polls", drainPolls.Load())
	}
	terminated := prov.TerminatedNames()
	if len(terminated) != 1 || terminated[0] != "node-b" {
		t.Fatalf("expected node-b to be terminated, got %v", terminated)
	}

	// Second SCALE_IN at min_nodes=1 must be REJECTED.
	resMin, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "ROME-in-2",
		DecisionId: 11,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	})
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(min_nodes) failed: %v", err)
	}
	if resMin.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED at min_nodes, got %v", resMin.Outcome)
	}
}

// TestInfraControllerHoldDeadlineMismatchAndFailureRecovery checks HOLD completion,
// deadline expiration, ring mismatch rejection, cooldown, and quota release on provision error.
func TestInfraControllerHoldDeadlineMismatchAndFailureRecovery(t *testing.T) {
	area := fmt.Sprintf("IC-FAIL-%d", time.Now().UnixNano())
	prov := &fakeNodeProvider{
		onProvision: func(_ provider.ProvisionSpec) (provider.NodeRef, error) {
			return provider.NodeRef{}, errors.New("datacenter out of capacity")
		},
	}

	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:              area,
		RingID:            "amd64",
		MinNodes:          0,
		MaxNodes:          1,
		Cooldown:          120 * time.Millisecond,
		BootTimeout:       time.Second,
		DrainPollInterval: 15 * time.Millisecond,
	}, prov)
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	t.Cleanup(ctrl.Close)

	client := startTestInfraGRPCServer(t, ctrl)

	// HOLD completes immediately.
	holdRes, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "hold-1",
		DecisionId: 1,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD,
	})
	if err != nil || holdRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED {
		t.Fatalf("expected HOLD to return COMPLETED, got res=%v err=%v", holdRes, err)
	}

	// Ring mismatch is rejected.
	mismatchRes, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "mismatch-1",
		DecisionId: 2,
		RingId:     "arm64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	})
	if err != nil || mismatchRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED on ring mismatch, got res=%v err=%v", mismatchRes, err)
	}

	// Expired deadline is rejected.
	expiredRes, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "expired-1",
		DecisionId: 3,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
		DeadlineS:  1.0, // epoch 1970 -> already expired
	})
	if err != nil || expiredRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED on expired deadline, got res=%v err=%v", expiredRes, err)
	}

	// Provision failure must mark command FAILED and release the reserved quota slot.
	failRes, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "fail-1",
		DecisionId: 4,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	})
	if err != nil || failRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED before async failure, got res=%v err=%v", failRes, err)
	}
	waitForInfraCommandOutcome(t, client, "fail-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, 2*time.Second)

	// Immediate retry during cooldown must be REJECTED.
	coolRes, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId:  "cool-1",
		DecisionId: 5,
		RingId:     "amd64",
		Action:     infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	})
	if err != nil || coolRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED during cooldown, got res=%v err=%v", coolRes, err)
	}

	// After cooldown expires, quota must be restored (remaining_quota == 1, can_scale_out == true).
	time.Sleep(140 * time.Millisecond)
	obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64"})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obs.RemainingQuota != 1 || !obs.CanScaleOut || obs.ProvisioningNodes != 0 {
		t.Fatalf("expected quota restored after failed provision and cooldown, got quota=%d canOut=%v prov=%d",
			obs.RemainingQuota, obs.CanScaleOut, obs.ProvisioningNodes)
	}
}

type fixedIntervalPowerMeter struct {
	energyKWh float64
	reads     atomic.Int32
}

func (m *fixedIntervalPowerMeter) Advance(_ time.Time, _ power.NodeSample) {}

func (m *fixedIntervalPowerMeter) IntervalEnergyKWh(_ context.Context, _ time.Time, _ power.NodeSample, _ bool) (float64, error) {
	m.reads.Add(1)
	return m.energyKWh, nil
}

type fixedIntervalCostMeter struct {
	cost  float64
	reads atomic.Int32
}

func (m *fixedIntervalCostMeter) Advance(_ time.Time, _ cost.NodeSample) {}

func (m *fixedIntervalCostMeter) IntervalCost(_ context.Context, _ time.Time, _ cost.NodeSample, _ bool) (float64, error) {
	m.reads.Add(1)
	return m.cost, nil
}

func TestPowerMeterLinearAndCustom(t *testing.T) {
	meter := power.NewLinearMeter(power.Profile{
		IdleWatts:  20.0,
		BusyWatts:  60.0,
		BootWatts:  45.0,
		DrainWatts: 25.0,
	})
	if got := meter.NodePowerWatts(power.NodeSample{State: power.NodeStateReady, CPUUtil: 0.5}); !almostEqual(got, 40.0, 1e-9) {
		t.Fatalf("expected 40W at 50%% CPU, got %f", got)
	}
	if got := meter.NodePowerWatts(power.NodeSample{State: power.NodeStateProvisioning}); !almostEqual(got, 45.0, 1e-9) {
		t.Fatalf("expected 45W while provisioning, got %f", got)
	}
	if got := meter.NodePowerWatts(power.NodeSample{State: power.NodeStateDraining}); !almostEqual(got, 25.0, 1e-9) {
		t.Fatalf("expected 25W while draining, got %f", got)
	}

	hourly := cost.NewHourlyMeter(cost.Profile{CostPerNodeHour: 3.6})
	if got := hourly.NodeCostPerHour(cost.NodeSample{State: cost.NodeStateReady}); !almostEqual(got, 3.6, 1e-9) {
		t.Fatalf("expected 3.6/h from HourlyMeter, got %f", got)
	}

	// Verify custom per-node power.Meter and cost.Meter injection via Controller's Trackers.
	area := fmt.Sprintf("IC-PM-%d", time.Now().UnixNano())
	publishTestPeer(t, area, "node-pm-1", "amd64", "amd64", "127.0.0.1:19999", 0)
	customPower := &fixedIntervalPowerMeter{energyKWh: 0.0123}
	customCost := &fixedIntervalCostMeter{cost: 0.456}
	pt := power.NewTracker(nil)
	pt.SetNodeMeter("node-pm-1", customPower)
	ct := cost.NewTracker(nil)
	ct.SetNodeMeter("node-pm-1", customCost)

	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:         area,
		RingID:       "amd64",
		Arch:         "amd64",
		MinNodes:     1,
		MaxNodes:     2,
		PowerTracker: pt,
		CostTracker:  ct,
	}, &fakeNodeProvider{})
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	defer ctrl.Close()

	if err := ctrl.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}
	obs, err := ctrl.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64", ResetInterval: true})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if customPower.reads.Load() != 1 || !almostEqual(obs.IntervalEnergyKwh, 0.0123, 1e-9) {
		t.Fatalf("expected custom power.Meter to return 0.0123 kWh directly, reads=%d energy=%f",
			customPower.reads.Load(), obs.IntervalEnergyKwh)
	}
	if customCost.reads.Load() != 1 || !almostEqual(obs.IntervalAllocationCost, 0.456, 1e-9) {
		t.Fatalf("expected custom cost.Meter to return 0.456 directly, reads=%d cost=%f",
			customCost.reads.Load(), obs.IntervalAllocationCost)
	}
}

func TestPerNodePowerAndCostMeters(t *testing.T) {
	t0 := time.Unix(1000, 0)
	t1 := t0.Add(10 * time.Second)

	// Per-ring power.Tracker: node-a has an explicit override (72W), node-b uses ring default (36W).
	// Over 10s: (72 + 36) * 10 / 3_600_000 = 0.0003 kWh.
	pt := power.NewTracker(power.LinearFactory(power.Profile{IdleWatts: 36, BusyWatts: 36}))
	pt.SetNodeMeter("node-a", power.NewLinearMeter(power.Profile{IdleWatts: 72, BusyWatts: 72}))

	powerSamples := []power.NodeSample{
		{NodeName: "node-a", RingID: "ring-x86", State: power.NodeStateReady, CPUUtil: 0},
		{NodeName: "node-b", RingID: "ring-x86", State: power.NodeStateReady, CPUUtil: 0},
	}
	pt.Advance(t0, powerSamples)
	energy, err := pt.IntervalEnergyKWh(context.Background(), t1, powerSamples, true)
	if err != nil {
		t.Fatalf("IntervalEnergyKWh failed: %v", err)
	}
	if !almostEqual(energy, 0.0003, 1e-12) {
		t.Fatalf("expected 0.0003 kWh from power.Tracker, got %.12f", energy)
	}

	// Per-ring cost.Tracker: node-a has an explicit override (7.2/h), node-b uses ring default (3.6/h).
	// Over 10s: (0.002 + 0.001) * 10 = 0.03.
	ct := cost.NewTracker(cost.HourlyFactory(cost.Profile{CostPerNodeHour: 3.6}))
	ct.SetNodeMeter("node-a", cost.NewHourlyMeter(cost.Profile{CostPerNodeHour: 7.2}))

	costSamples := []cost.NodeSample{
		{NodeName: "node-a", RingID: "ring-x86", State: cost.NodeStateReady},
		{NodeName: "node-b", RingID: "ring-x86", State: cost.NodeStateReady},
	}
	ct.Advance(t0, costSamples)
	totalCost, err := ct.IntervalCost(context.Background(), t1, costSamples, true)
	if err != nil {
		t.Fatalf("IntervalCost failed: %v", err)
	}
	if !almostEqual(totalCost, 0.03, 1e-12) {
		t.Fatalf("expected 0.03 from cost.Tracker, got %.12f", totalCost)
	}
}

func TestRAPLMeterDeltaResetAndWrapAround(t *testing.T) {
	dir := t.TempDir()
	energyFile := filepath.Join(dir, "energy_uj")
	maxFile := filepath.Join(dir, "max_energy_range_uj")

	if err := os.WriteFile(maxFile, []byte("10000000000\n"), 0o600); err != nil {
		t.Fatalf("write max_energy_range_uj: %v", err)
	}
	if err := os.WriteFile(energyFile, []byte("5000000000\n"), 0o600); err != nil {
		t.Fatalf("write energy_uj: %v", err)
	}

	m := power.NewRAPLMeter(dir)
	ctx := context.Background()
	sample := power.NodeSample{NodeName: "hw-1", State: power.NodeStateReady}

	// First read initializes baseline and returns 0.
	e0, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, true)
	if err != nil || e0 != 0 {
		t.Fatalf("expected 0 on baseline read, got e=%f err=%v", e0, err)
	}

	// Advance counter by 3.6e9 uJ (= 0.001 kWh).
	if err := os.WriteFile(energyFile, []byte("8600000000\n"), 0o600); err != nil {
		t.Fatalf("write energy_uj: %v", err)
	}
	e1, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, false)
	if err != nil || !almostEqual(e1, 0.001, 1e-12) {
		t.Fatalf("expected 0.001 kWh (reset=false), got e=%.12f err=%v", e1, err)
	}
	e2, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, true)
	if err != nil || !almostEqual(e2, 0.001, 1e-12) {
		t.Fatalf("expected 0.001 kWh (reset=true), got e=%.12f err=%v", e2, err)
	}

	// Wrap-around past max_energy_range_uj (10.0e9): (10.0e9 - 8.6e9) + 2.2e9 = 3.6e9 uJ (= 0.001 kWh).
	if err := os.WriteFile(energyFile, []byte("2200000000\n"), 0o600); err != nil {
		t.Fatalf("write energy_uj wrap: %v", err)
	}
	eWrap, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, true)
	if err != nil || !almostEqual(eWrap, 0.001, 1e-12) {
		t.Fatalf("expected 0.001 kWh across wrap-around, got e=%.12f err=%v", eWrap, err)
	}
}

func TestHTTPCounterMeterAndMixedTracker(t *testing.T) {
	var joules atomic.Int64
	joules.Store(1_000_000)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/energy" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, `{"energy_joules": %d}`, joules.Load())
	}))
	defer srv.Close()

	// Mix a remote HTTP hardware counter on node-hw with a LinearMeter default on node-sim.
	tracker := power.NewTracker(power.LinearFactory(power.Profile{IdleWatts: 36, BusyWatts: 36}))
	tracker.SetNodeMeter("node-hw", power.NewHTTPCounterMeter("", "/energy", srv.Client()))

	t0 := time.Unix(2000, 0)
	t1 := t0.Add(10 * time.Second)
	samples := []power.NodeSample{
		{NodeName: "node-hw", APIURL: srv.URL, State: power.NodeStateReady},
		{NodeName: "node-sim", State: power.NodeStateReady},
	}

	ctx := context.Background()
	tracker.Advance(t0, samples)
	eInit, err := tracker.IntervalEnergyKWh(ctx, t0, samples, true)
	if err != nil || !almostEqual(eInit, 0, 1e-12) {
		t.Fatalf("expected 0 kWh on initial baseline, got e=%.12f err=%v", eInit, err)
	}

	// Hardware node consumes 3600 J (= 0.001 kWh); linear node consumes 36W * 10s = 360 J (= 0.0001 kWh).
	joules.Add(3600)
	eTotal, err := tracker.IntervalEnergyKWh(ctx, t1, samples, true)
	if err != nil || !almostEqual(eTotal, 0.0011, 1e-12) {
		t.Fatalf("expected 0.0011 kWh from mixed HTTP+Linear tracker, got e=%.12f err=%v", eTotal, err)
	}
}

func TestPrometheusContainerMeter(t *testing.T) {
	var containerJoules atomic.Int64
	containerJoules.Store(5000)
	var lastQuery atomic.Value

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		lastQuery.Store(r.URL.Query().Get("query"))
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1700000000,"%d"]}]}}`, containerJoules.Load())
	}))
	defer srv.Close()

	factory, err := power.NewFactory(power.Config{
		Kind:          "prometheus",
		PrometheusURL: srv.URL,
	})
	if err != nil {
		t.Fatalf("NewFactory(prometheus) failed: %v", err)
	}

	m := factory()
	ctx := context.Background()
	sample := power.NodeSample{
		NodeName:   "x86-1",
		ProviderID: "docker-cid-abc123",
		State:      power.NodeStateReady,
	}

	// First read establishes baseline (0 kWh) and formats PromQL with container ProviderID.
	e0, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, true)
	if err != nil || e0 != 0 {
		t.Fatalf("expected 0 on baseline read, got e=%f err=%v", e0, err)
	}
	wantQuery := `sum(kepler_container_joules_total{container_id="docker-cid-abc123"})`
	if gotQuery, _ := lastQuery.Load().(string); gotQuery != wantQuery {
		t.Fatalf("expected PromQL %q, got %q", wantQuery, gotQuery)
	}

	// Container consumes 7200 J (= 0.002 kWh).
	containerJoules.Add(7200)
	e1, err := m.IntervalEnergyKWh(ctx, time.Now(), sample, true)
	if err != nil || !almostEqual(e1, 0.002, 1e-12) {
		t.Fatalf("expected 0.002 kWh from PrometheusMeter, got e=%.12f err=%v", e1, err)
	}
}

func TestScaleToZeroWakeOnDemandAndTimeout(t *testing.T) {
	// Case 1: 3 concurrent requests arrive on a 0-node ring -> waker triggers once, all 3 wake up on NotifyReady.
	holder := wake.NewHolder(0)
	var wakeCalls atomic.Int32
	holder.RegisterRing("amd64", "amd64", 500*time.Millisecond, func(_ context.Context, ringID string) error {
		wakeCalls.Add(1)
		time.Sleep(40 * time.Millisecond)
		holder.NotifyReady(ringID)
		return nil
	})
	// Case 2: a second ring on the same holder with a shorter per-ring hold timeout times out independently.
	holder.RegisterRing("arm64", "arm64", 50*time.Millisecond, func(_ context.Context, _ string) error {
		return nil
	})

	var wg sync.WaitGroup
	var wokenCount atomic.Int32
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if holder.HoldAndWake(context.Background(), "amd64") {
				wokenCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if wokenCount.Load() != 3 {
		t.Fatalf("expected all 3 held requests to wake up, got %d", wokenCount.Load())
	}
	if wakeCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 wake-on-demand trigger, got %d", wakeCalls.Load())
	}

	if holder.HoldAndWake(context.Background(), "arm64") {
		t.Fatalf("expected HoldAndWake on arm64 to time out and return false")
	}
}

func TestMABTelemetryRatesAndPerRingSnapshot(t *testing.T) {
	tracker := lbstats.NewRingTelemetryTracker()
	// 4 selections on arm: 2 executed on arm, 1 fallback to x86, 1 rejected ("")
	tracker.RecordMABSelection("arm", "arm")
	tracker.RecordMABSelection("arm", "arm")
	tracker.RecordMABSelection("arm", "x86")
	tracker.RecordMABSelection("arm", "")
	// 1 selection on x86: executed on x86
	tracker.RecordMABSelection("x86", "x86")

	// Sequential per-ring snapshot+reset (as done by separate Infra Controllers within the same tick)
	armSnap := tracker.SnapshotRing("arm", true)
	x86Snap := tracker.SnapshotRing("x86", true)

	// Total selections = 5 -> arm share = 4/5 = 0.8, x86 share = 1/5 = 0.2
	if !almostEqual(armSnap.MABSelectedShare, 0.8, 1e-9) {
		t.Fatalf("expected arm MABSelectedShare=0.8, got %f", armSnap.MABSelectedShare)
	}
	if !almostEqual(x86Snap.MABSelectedShare, 0.2, 1e-9) {
		t.Fatalf("expected x86 MABSelectedShare=0.2, got %f", x86Snap.MABSelectedShare)
	}
	// arm fallbacks_out = 2 / 4 = 0.5; arm fallbacks_in = 0 / 2 = 0.0
	if !almostEqual(armSnap.MABFallbackRate, 0.5, 1e-9) || !almostEqual(armSnap.MABFallbackInRate, 0.0, 1e-9) {
		t.Fatalf("unexpected arm fallback rates: out=%f in=%f", armSnap.MABFallbackRate, armSnap.MABFallbackInRate)
	}
	// x86 fallbacks_out = 0 / 1 = 0.0; x86 fallbacks_in = 1 / 2 = 0.5
	if !almostEqual(x86Snap.MABFallbackRate, 0.0, 1e-9) || !almostEqual(x86Snap.MABFallbackInRate, 0.5, 1e-9) {
		t.Fatalf("unexpected x86 fallback rates: out=%f in=%f", x86Snap.MABFallbackRate, x86Snap.MABFallbackInRate)
	}
}

type fakeStandbyProvider struct {
	fakeNodeProvider
	suspended atomic.Int32
	resumed   atomic.Int32
	onResume  func(ref provider.NodeRef)
}

func (p *fakeStandbyProvider) SuspendNode(_ context.Context, _ provider.NodeRef) error {
	p.suspended.Add(1)
	return nil
}

func (p *fakeStandbyProvider) ResumeNode(_ context.Context, ref provider.NodeRef) error {
	p.resumed.Add(1)
	if p.onResume != nil {
		p.onResume(ref)
	}
	return nil
}

func TestInfraControllerStandbySuspendResumeAndUnsupportedProvider(t *testing.T) {
	// 1. Provider without StandbyNodeProvider: StandbyEnabled=true gracefully falls back to TerminateNode.
	area := fmt.Sprintf("IC-STANDBY-%d", time.Now().UnixNano())
	publishTestPeer(t, area, "node-plain-1", "amd64", "amd64", "127.0.0.1:19101", 0)
	noStandby := &fakeNodeProvider{}
	ctrlPlain, err := infracontroller.NewController(infracontroller.Config{
		Area:              area,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          2,
		StandbyEnabled:    true,
		MaxStandbyNodes:   1,
		DrainTimeout:      time.Second,
		DrainPollInterval: 20 * time.Millisecond,
	}, noStandby)
	if err != nil {
		t.Fatalf("NewController(noStandby) failed: %v", err)
	}
	t.Cleanup(ctrlPlain.Close)
	if err := ctrlPlain.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}
	clientPlain := startTestInfraGRPCServer(t, ctrlPlain)
	if _, err := clientPlain.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "plain-in-1",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	}); err != nil {
		t.Fatalf("ExecuteScalingCommand failed: %v", err)
	}
	waitForInfraCommandOutcome(t, clientPlain, "plain-in-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)
	if len(noStandby.TerminatedNames()) != 1 {
		t.Fatalf("expected provider without StandbyNodeProvider to terminate node, got terminated=%d", len(noStandby.TerminatedNames()))
	}

	// 2. Provider with StandbyNodeProvider: SCALE_IN suspends up to MaxStandbyNodes=1, next SCALE_IN terminates,
	//    and SCALE_OUT resumes from STANDBY instead of cold-provisioning.
	area2 := fmt.Sprintf("IC-STANDBY2-%d", time.Now().UnixNano())
	publishTestPeer(t, area2, "node-sb-1", "amd64", "amd64", "127.0.0.1:19102", 0)
	publishTestPeer(t, area2, "node-sb-2", "amd64", "amd64", "127.0.0.1:19103", 0)

	sp := &fakeStandbyProvider{
		fakeNodeProvider: fakeNodeProvider{
			onTerminate: func(ref provider.NodeRef) error {
				deleteEtcdTestKey(fmt.Sprintf("registry/%s/amd64/%s", area2, ref.NodeName))
				return nil
			},
		},
		onResume: func(ref provider.NodeRef) {
			publishTestPeer(t, area2, ref.NodeName, "amd64", "amd64", "127.0.0.1:19102", 0)
		},
	}
	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:              area2,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          2,
		StandbyEnabled:    true,
		MaxStandbyNodes:   1,
		BootTimeout:       2 * time.Second,
		DrainTimeout:      time.Second,
		DrainPollInterval: 20 * time.Millisecond,
		PowerTracker: power.NewTracker(power.LinearFactory(power.Profile{
			IdleWatts:    20,
			BusyWatts:    60,
			StandbyWatts: 2,
		})),
		CostTracker: cost.NewTracker(cost.HourlyFactory(cost.Profile{
			CostPerNodeHour:        1.0,
			StandbyCostPerNodeHour: 0.2,
		})),
	}, sp)
	if err != nil {
		t.Fatalf("NewController(standby) failed: %v", err)
	}
	t.Cleanup(ctrl.Close)
	if err := ctrl.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}
	client := startTestInfraGRPCServer(t, ctrl)

	// First scale-in: should SUSPEND node-sb-1 into STANDBY.
	if _, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "sb-in-1",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	}); err != nil {
		t.Fatalf("ExecuteScalingCommand(sb-in-1) failed: %v", err)
	}
	waitForInfraCommandOutcome(t, client, "sb-in-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)
	if sp.suspended.Load() != 1 || len(sp.TerminatedNames()) != 0 {
		t.Fatalf("expected 1 suspend and 0 terminate, got suspended=%d terminated=%d", sp.suspended.Load(), len(sp.TerminatedNames()))
	}

	obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64", ResetInterval: false})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obs.ReadyNodes != 1 || obs.StandbyNodes != 1 || !obs.CanScaleOut {
		t.Fatalf("expected ready=1 standby=1 can_scale_out=true, got ready=%d standby=%d can_out=%v",
			obs.ReadyNodes, obs.StandbyNodes, obs.CanScaleOut)
	}

	// Second scale-in: already at MaxStandbyNodes=1 -> should TERMINATE node-sb-2.
	if _, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "sb-in-2",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	}); err != nil {
		t.Fatalf("ExecuteScalingCommand(sb-in-2) failed: %v", err)
	}
	waitForInfraCommandOutcome(t, client, "sb-in-2", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)
	if sp.suspended.Load() != 1 || len(sp.TerminatedNames()) != 1 {
		t.Fatalf("expected 1 suspend and 1 terminate after max_standby_nodes reached, got suspended=%d terminated=%d",
			sp.suspended.Load(), len(sp.TerminatedNames()))
	}

	// Scale-out: should RESUME node-sb-1 from STANDBY instead of calling ProvisionNode.
	if _, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "sb-out-1",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	}); err != nil {
		t.Fatalf("ExecuteScalingCommand(sb-out-1) failed: %v", err)
	}
	waitForInfraCommandOutcome(t, client, "sb-out-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)
	if sp.resumed.Load() != 1 || sp.ProvisionCount() != 0 {
		t.Fatalf("expected 1 resume and 0 cold provisions, got resumed=%d provisioned=%d",
			sp.resumed.Load(), sp.ProvisionCount())
	}
	obs2, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64", ResetInterval: false})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obs2.StandbyNodes != 0 || obs2.ReadyNodes != 1 {
		t.Fatalf("expected ready=1 standby=0 after resume, got ready=%d standby=%d", obs2.ReadyNodes, obs2.StandbyNodes)
	}

	// 3. Standby timeout: a node left in STANDBY past StandbyTimeout is automatically terminated.
	area3 := fmt.Sprintf("IC-STANDBY3-%d", time.Now().UnixNano())
	publishTestPeer(t, area3, "node-ttl-1", "amd64", "amd64", "127.0.0.1:19104", 0)
	spTTL := &fakeStandbyProvider{
		fakeNodeProvider: fakeNodeProvider{
			onTerminate: func(ref provider.NodeRef) error {
				deleteEtcdTestKey(fmt.Sprintf("registry/%s/amd64/%s", area3, ref.NodeName))
				return nil
			},
		},
	}
	ctrlTTL, err := infracontroller.NewController(infracontroller.Config{
		Area:              area3,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          2,
		StandbyEnabled:    true,
		MaxStandbyNodes:   1,
		StandbyTimeout:    80 * time.Millisecond,
		DrainTimeout:      time.Second,
		DrainPollInterval: 15 * time.Millisecond,
	}, spTTL)
	if err != nil {
		t.Fatalf("NewController(standby TTL) failed: %v", err)
	}
	t.Cleanup(ctrlTTL.Close)
	if err := ctrlTTL.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}
	clientTTL := startTestInfraGRPCServer(t, ctrlTTL)
	if _, err := clientTTL.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "ttl-in-1",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
	}); err != nil {
		t.Fatalf("ExecuteScalingCommand(ttl-in-1) failed: %v", err)
	}
	waitForInfraCommandOutcome(t, clientTTL, "ttl-in-1", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(spTTL.TerminatedNames()) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(spTTL.TerminatedNames()) != 1 {
		t.Fatalf("expected standby node to be terminated after StandbyTimeout, got terminated=%d", len(spTTL.TerminatedNames()))
	}
	obsTTL, err := clientTTL.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64", ResetInterval: false})
	if err != nil {
		t.Fatalf("ObserveRing(TTL) failed: %v", err)
	}
	if obsTTL.StandbyNodes != 0 || obsTTL.ReadyNodes != 0 {
		t.Fatalf("expected ready=0 standby=0 after standby timeout, got ready=%d standby=%d", obsTTL.ReadyNodes, obsTTL.StandbyNodes)
	}
}

func TestInfraControllerWakeRingRPC(t *testing.T) {
	area := fmt.Sprintf("IC-WAKE-%d", time.Now().UnixNano())
	var provisioned atomic.Int32
	fp := &fakeNodeProvider{
		onProvision: func(spec provider.ProvisionSpec) (provider.NodeRef, error) {
			provisioned.Add(1)
			publishTestPeer(t, area, spec.NodeName, "amd64", "amd64", "127.0.0.1:19201", 0)
			return provider.NodeRef{NodeName: spec.NodeName, ProviderID: "wake-" + spec.NodeName}, nil
		},
	}
	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:              area,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          2,
		Cooldown:          10 * time.Second,
		BootTimeout:       2 * time.Second,
		DrainPollInterval: 20 * time.Millisecond,
	}, fp)
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	t.Cleanup(ctrl.Close)

	client := startTestInfraGRPCServer(t, ctrl)

	// 1. Mismatched ring ID must be rejected.
	wrongRes, err := client.WakeRing(context.Background(), &infrascalerv1.WakeRingRequest{RingId: "arm64"})
	if err != nil {
		t.Fatalf("WakeRing(wrong) returned RPC error: %v", err)
	}
	if wrongRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED for mismatched ring, got %v", wrongRes.Outcome)
	}

	// 2. WakeRing on a 0-node ring starts provisioning and brings ReadyNodes to 1.
	wakeRes, err := client.WakeRing(context.Background(), &infrascalerv1.WakeRingRequest{RingId: "amd64"})
	if err != nil {
		t.Fatalf("WakeRing(amd64) returned error: %v", err)
	}
	if wakeRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED on cold WakeRing, got %v (%s)", wakeRes.Outcome, wakeRes.GetReason())
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64"})
		if err == nil && obs.ReadyNodes == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64"})
	if err != nil || obs.ReadyNodes != 1 {
		t.Fatalf("expected ReadyNodes=1 after WakeRing, got ready=%d err=%v", obs.GetReadyNodes(), err)
	}

	waitForInfraCommandOutcome(t, client, wakeRes.Command.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 2*time.Second)
	// 3. Subsequent WakeRing when ring already has ready nodes must be a no-op (COMPLETED, no extra provision).
	noopRes, err := client.WakeRing(context.Background(), &infrascalerv1.WakeRingRequest{RingId: "amd64"})
	if err != nil {
		t.Fatalf("second WakeRing returned error: %v", err)
	}
	if noopRes.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED {
		t.Fatalf("expected COMPLETED no-op when ring already has ready nodes, got %v", noopRes.Outcome)
	}
	if s := ctrl.Stats(); s.WakeRequests != 3 || s.WakeRejected != 1 || s.WakeNoop != 1 || s.WakeProvisioned != 1 || s.Recent[0].Origin != "wake" {
		t.Fatalf("unexpected wake counters %+v", s.Counters)
	}
	if got := provisioned.Load(); got != 1 {
		t.Fatalf("expected exactly 1 provisioned node, got %d", got)
	}
}

func TestInfraControllerMultiNodeCountWithCooldownAndStandby(t *testing.T) {
	// 1. Multi-node SCALE_IN (count=3) with Cooldown=30s and MaxStandbyNodes=1:
	//    all 3 nodes must drain in one command (1 suspended to STANDBY, 2 terminated),
	//    and a follow-up command immediately after must be rejected by cooldown.
	area := fmt.Sprintf("IC-MULTI-%d", time.Now().UnixNano())
	for i := 1; i <= 4; i++ {
		publishTestPeer(t, area, fmt.Sprintf("node-m-%d", i), "amd64", "amd64", fmt.Sprintf("127.0.0.1:%d", 19300+i), 0)
	}
	sp := &fakeStandbyProvider{
		fakeNodeProvider: fakeNodeProvider{
			onTerminate: func(ref provider.NodeRef) error {
				deleteEtcdTestKey(fmt.Sprintf("registry/%s/amd64/%s", area, ref.NodeName))
				return nil
			},
		},
		onResume: func(ref provider.NodeRef) {
			publishTestPeer(t, area, ref.NodeName, "amd64", "amd64", "127.0.0.1:19301", 0)
		},
	}
	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area:              area,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          5,
		Cooldown:          30 * time.Second,
		StandbyEnabled:    true,
		MaxStandbyNodes:   1,
		BootTimeout:       2 * time.Second,
		DrainTimeout:      time.Second,
		DrainPollInterval: 20 * time.Millisecond,
	}, sp)
	if err != nil {
		t.Fatalf("NewController failed: %v", err)
	}
	t.Cleanup(ctrl.Close)
	if err := ctrl.SyncNodes(context.Background()); err != nil {
		t.Fatalf("SyncNodes failed: %v", err)
	}
	client := startTestInfraGRPCServer(t, ctrl)

	resIn, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "multi-in-3",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
		Count:     3,
	})
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(multi-in-3) failed: %v", err)
	}
	if resIn.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED for count=3 scale-in, got %v (%s)", resIn.Outcome, resIn.GetReason())
	}
	if names := strings.Split(resIn.GetNodeName(), ","); len(names) != 3 {
		t.Fatalf("expected 3 comma-separated node names, got %q", resIn.GetNodeName())
	}
	waitForInfraCommandOutcome(t, client, "multi-in-3", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)

	if sp.suspended.Load() != 1 || len(sp.TerminatedNames()) != 2 {
		t.Fatalf("expected 1 suspended (MaxStandbyNodes=1) and 2 terminated, got suspended=%d terminated=%d",
			sp.suspended.Load(), len(sp.TerminatedNames()))
	}
	obs, err := client.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64"})
	if err != nil {
		t.Fatalf("ObserveRing failed: %v", err)
	}
	if obs.ReadyNodes != 1 || obs.StandbyNodes != 1 {
		t.Fatalf("expected ready=1 standby=1 after count=3 scale-in, got ready=%d standby=%d",
			obs.ReadyNodes, obs.StandbyNodes)
	}

	// Immediate follow-up command must still be blocked by Cooldown=30s.
	blocked, err := client.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "multi-in-blocked",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN,
		Count:     1,
	})
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(blocked) returned RPC error: %v", err)
	}
	if blocked.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED {
		t.Fatalf("expected REJECTED due to cooldown, got %v", blocked.Outcome)
	}

	// 2. Multi-node SCALE_OUT (count=3) with Cooldown=30s: all 3 new nodes boot in one command.
	area2 := fmt.Sprintf("IC-MULTI-OUT-%d", time.Now().UnixNano())
	var provCount atomic.Int32
	fpOut := &fakeNodeProvider{
		onProvision: func(spec provider.ProvisionSpec) (provider.NodeRef, error) {
			idx := provCount.Add(1)
			publishTestPeer(t, area2, spec.NodeName, "amd64", "amd64", fmt.Sprintf("127.0.0.1:%d", 19400+idx), 0)
			return provider.NodeRef{NodeName: spec.NodeName, ProviderID: "p-" + spec.NodeName}, nil
		},
	}
	ctrlOut, err := infracontroller.NewController(infracontroller.Config{
		Area:              area2,
		RingID:            "amd64",
		Arch:              "amd64",
		MinNodes:          0,
		MaxNodes:          4,
		Cooldown:          30 * time.Second,
		BootTimeout:       2 * time.Second,
		DrainPollInterval: 20 * time.Millisecond,
	}, fpOut)
	if err != nil {
		t.Fatalf("NewController(out) failed: %v", err)
	}
	t.Cleanup(ctrlOut.Close)
	clientOut := startTestInfraGRPCServer(t, ctrlOut)

	resOut, err := clientOut.ExecuteScalingCommand(context.Background(), &infrascalerv1.ScalingCommand{
		CommandId: "multi-out-3",
		RingId:    "amd64",
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
		Count:     3,
	})
	if err != nil {
		t.Fatalf("ExecuteScalingCommand(multi-out-3) failed: %v", err)
	}
	if resOut.Outcome != infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
		t.Fatalf("expected ACCEPTED for count=3 scale-out, got %v (%s)", resOut.Outcome, resOut.GetReason())
	}
	waitForInfraCommandOutcome(t, clientOut, "multi-out-3", infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)

	obsOut, err := clientOut.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{RingId: "amd64"})
	if err != nil {
		t.Fatalf("ObserveRing(out) failed: %v", err)
	}
	if obsOut.ReadyNodes != 3 || provCount.Load() != 3 {
		t.Fatalf("expected 3 ready/provisioned nodes, got ready=%d provisioned=%d", obsOut.ReadyNodes, provCount.Load())
	}
}

func TestInfraControllerMonitoring(t *testing.T) {
	var calls atomic.Int32
	lb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); http.Error(w, "unavailable", 503) }))
	defer lb.Close()
	ctrl, err := infracontroller.NewController(infracontroller.Config{Area: fmt.Sprintf("IC-MON-%d", time.Now().UnixNano()), RingID: "amd64", MaxNodes: 3, LBBaseURL: lb.URL}, &fakeNodeProvider{})
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()
	h := icapi.Handler(ctrl, "test-ic")
	read := func() map[string]any {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, icapi.Path, nil))
		var body struct{ Stats map[string]any }
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatal(w.Body.String())
		}
		return body.Stats["observation"].(map[string]any)
	}
	if read()["last_observed_at"] != nil {
		t.Fatal("unexpected observation")
	}
	if _, err := ctrl.ObserveRing(context.Background(), &infrascalerv1.ObserveRingRequest{ResetInterval: true}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		o := read()
		source := o["lb"].(map[string]any)
		if o["total"] != float64(1) || source["available"] != false || source["traffic"] != nil || calls.Load() != 1 {
			t.Fatalf("unexpected observation %+v", o)
		}
	}
}

func BenchmarkInfraControllerMonitoring(b *testing.B) {
	ctrl, err := infracontroller.NewController(infracontroller.Config{Area: "bench", RingID: "amd64", MaxNodes: 8, CommandHistoryLimit: 5}, &fakeNodeProvider{})
	if err != nil {
		b.Fatal(err)
	}
	defer ctrl.Close()
	for i := 0; i < 5; i++ {
		_, err := ctrl.ExecuteCommand(context.Background(), &infrascalerv1.ScalingCommand{CommandId: fmt.Sprint(i), Action: infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD})
		if err != nil {
			b.Fatal(err)
		}
	}
	h := icapi.Handler(ctrl, "bench")
	req := httptest.NewRequest(http.MethodGet, icapi.Path, nil)
	b.Run("Stats", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			ctrl.Stats()
		}
	})
	b.Run("HTTP", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			h.ServeHTTP(httptest.NewRecorder(), req)
		}
	})
}

func TestInfraControllerPartialBatchMonitoring(t *testing.T) {
	var attempts atomic.Int32
	fp := &fakeNodeProvider{onProvision: func(spec provider.ProvisionSpec) (provider.NodeRef, error) {
		if attempts.Add(1) == 1 {
			return provider.NodeRef{}, errors.New("unavailable")
		}
		publishTestPeer(t, spec.Area, spec.NodeName, spec.RingID, spec.Arch, "127.0.0.1:19451", 0)
		return provider.NodeRef{NodeName: spec.NodeName}, nil
	}}
	ctrl, err := infracontroller.NewController(infracontroller.Config{
		Area: fmt.Sprintf("IC-PARTIAL-%d", time.Now().UnixNano()), RingID: "amd64", MaxNodes: 4,
		Flavors: []flavor.NodeFlavor{{Name: "large", CPUs: 4, MemoryMB: 2048, Weight: 2}},
	}, fp)
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()
	client := startTestInfraGRPCServer(t, ctrl)
	cmd := &infrascalerv1.ScalingCommand{CommandId: "partial", Action: infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT, Count: 2}
	if _, err := client.ExecuteScalingCommand(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	waitForInfraCommandOutcome(t, client, cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, 3*time.Second)
	s := ctrl.Stats()
	if s.Partial != 1 || s.Completed != 0 || s.ScaleOutCompleted != 1 || s.ScaleOutFailed != 1 || s.Recent[0].Result != "partial" || s.Failures["provision"] != 1 {
		t.Fatalf("unexpected batch %+v", s)
	}
	if s.ReadyNodes != 2 || s.Pool.Counts[infracontroller.NodeStateReady] != 1 || s.Flavors["large"].Selected != 2 || s.Flavors["large"].Boot.Count != 1 {
		t.Fatalf("unexpected pool %+v", s.Pool)
	}
	w := s.Timings["scale_out"]
	if len(w.Values()) != 1 {
		t.Fatal("missing successful timing")
	}
	dashboard := ctrl.NewDashboard(infracontroller.DashboardMeta{}, ui.Config{}, nil, false)
	if !strings.Contains(dashboard.RenderFrame(140, 60), "partial") {
		t.Fatal("missing recent command in dashboard")
	}
}
