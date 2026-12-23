package infracontroller

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/logging"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"github.com/serverledge-faas/serverledge/internal/registration"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
	"google.golang.org/protobuf/proto"
)

// NodeState represents the lifecycle phase of a node managed by the Infra Controller.
type NodeState string

const (
	// NodeStateProvisioning means capacity has been requested and quota is reserved,
	// but the node has not yet registered in etcd as ready to serve traffic.
	NodeStateProvisioning NodeState = "provisioning"
	// NodeStateReady means the node is registered and eligible to serve invocations.
	NodeStateReady NodeState = "ready"
	// NodeStateDraining means the node has been deregistered and is waiting for
	// in-flight requests to finish before termination or suspension.
	NodeStateDraining NodeState = "draining"
	// NodeStateStandby means the node is suspended/paused (e.g. docker pause)
	// and can be resumed quickly on the next scale-out or wake-on-demand.
	NodeStateStandby NodeState = "standby"
)

// managedNode holds the controller's live lifecycle and utilization state for a single node.
type managedNode struct {
	Ref                provider.NodeRef
	Flavor             flavor.NodeFlavor
	State              NodeState
	ProvisionStartedAt time.Time
	ReadyAt            time.Time
	DrainStartedAt     time.Time
	SuspendOnDrain     bool
	StandbyStartedAt   time.Time
	standbyTimer       *time.Timer
	TotalCPUs          float64
	TotalMemMB         int64
	LastUsedCPU        float64
	LastUsedMemMB      int64
	LastCPUUtil        float64
	LastMemUtil        float64
	LastInFlight       int64
}

// commandBatchState tracks completion across 1..N concurrent node operations belonging to one ScalingCommand.
type commandBatchState struct {
	pending   int
	succeeded int
	failed    int
	firstErr  string
	multiNode bool
}

// Controller manages scaling, lifecycle transitions, quotas, idempotent command
// tracking, and observations for a single ring (machine_tag), supporting multiple node flavors.
type Controller struct {
	mu              sync.Mutex
	cfg             Config
	logger          *slog.Logger
	provider        provider.NodeProvider
	standbyProvider provider.StandbyNodeProvider
	flavorSelector  flavor.Selector
	powerTracker    *power.Tracker
	costTracker     *cost.Tracker
	httpClient      *http.Client

	nodes          map[string]*managedNode
	commands       map[string]*infrascalerv1.ScalingResult
	commandBatches map[string]*commandBatchState
	lastTelemetry  lbtelemetry.RingTelemetrySnapshot
	stateVersion   int64
	metrics        controllerMetrics

	lastTransitionAt time.Time
	nextNodeSeq      uint64

	// bgCtx is canceled when Close() is called so in-flight background operations stop cleanly.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup
}

// NewController validates cfg and initializes a new per-ring Infra Controller.
func NewController(cfg Config, nodeProvider provider.NodeProvider) (*Controller, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid infra controller config: %w", err)
	}
	if nodeProvider == nil {
		return nil, fmt.Errorf("node provider is required")
	}

	powerTracker := cfg.PowerTracker
	if powerTracker == nil {
		powerTracker = power.NewTracker(nil)
	}
	costTracker := cfg.CostTracker
	if costTracker == nil {
		costTracker = cost.NewTracker(nil)
	}

	baseLogger := cfg.Logger
	if baseLogger == nil {
		baseLogger = logging.L()
	}
	logger := baseLogger.With("ring", cfg.RingID)

	var standbyProvider provider.StandbyNodeProvider
	if cfg.StandbyEnabled {
		if sp, ok := nodeProvider.(provider.StandbyNodeProvider); ok {
			standbyProvider = sp
		} else {
			logger.Warn("standby enabled in config, but provider does not implement StandbyNodeProvider; standby disabled",
				"provider", fmt.Sprintf("%T", nodeProvider),
			)
		}
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Controller{
		cfg:             cfg,
		logger:          logger,
		provider:        nodeProvider,
		standbyProvider: standbyProvider,
		flavorSelector:  cfg.FlavorSelector,
		powerTracker:    powerTracker,
		costTracker:     costTracker,
		httpClient:      &http.Client{Timeout: defaultHTTPTimeout},
		nodes:           make(map[string]*managedNode),
		commands:        make(map[string]*infrascalerv1.ScalingResult),
		commandBatches:  make(map[string]*commandBatchState),
		bgCtx:           bgCtx,
		bgCancel:        bgCancel,
	}, nil
}

// Close cancels background scaling goroutines, stops standby timers, and waits for them to finish.
func (c *Controller) Close() {
	c.logger.Debug("closing controller and waiting for background tasks")
	c.mu.Lock()
	for _, n := range c.nodes {
		if n.standbyTimer != nil {
			n.standbyTimer.Stop()
			n.standbyTimer = nil
		}
	}
	c.mu.Unlock()
	c.bgCancel()
	c.wg.Wait()
	c.logger.Debug("controller closed")
}

// SyncNodes discovers worker nodes registered in etcd for this ring,
// imports new ones into the controller's state machine as READY, and prunes READY nodes
// that are no longer registered in etcd (e.g. externally terminated or lease-expired).
func (c *Controller) SyncNodes(_ context.Context) error {
	discovered, err := c.listRingNodesFromEtcd()
	if err != nil {
		return err
	}

	discoveredSet := make(map[string]struct{}, len(discovered))
	for _, n := range discovered {
		discoveredSet[n.Key] = struct{}{}
	}

	type retiredNode struct {
		pSample power.NodeSample
		cSample cost.NodeSample
	}

	now := time.Now()
	c.mu.Lock()

	c.advanceMetersLocked(now)
	changed := false
	imported := 0
	removed := 0
	var retired []retiredNode

	for _, n := range discovered {
		apiURL := n.APIUrl()
		if existing, ok := c.nodes[n.Key]; ok {
			// Refresh endpoint URL if it changed while keeping the tracked lifecycle state.
			if apiURL != "" && existing.Ref.APIURL != apiURL {
				c.logger.Debug("refreshed node endpoint from etcd", "node", n.Key, "api_url", apiURL)
				existing.Ref.APIURL = apiURL
			}
			continue
		}
		flavor := c.matchFlavor(n.Flavor, n.Weight)
		c.nodes[n.Key] = &managedNode{
			Ref: provider.NodeRef{
				NodeName: n.Key,
				APIURL:   apiURL,
			},
			Flavor:     flavor,
			State:      NodeStateReady,
			ReadyAt:    now,
			TotalCPUs:  flavor.CPUs,
			TotalMemMB: flavor.MemoryMB,
		}
		c.registerFlavorMetersLocked(n.Key, flavor)
		changed = true
		imported++
		c.logger.Info("discovered existing node from etcd",
			"node", n.Key,
			"api_url", apiURL,
			"flavor", flavor.Name,
			"cpus", flavor.CPUs,
			"memory_mb", flavor.MemoryMB,
		)
	}

	// Prune READY nodes that disappeared from etcd (external shutdown, crash, or expired lease).
	// Nodes in PROVISIONING, DRAINING, or STANDBY are legitimately absent from etcd and are preserved.
	for key, n := range c.nodes {
		if n.State != NodeStateReady {
			continue
		}
		if _, stillPresent := discoveredSet[key]; stillPresent {
			continue
		}
		pSample, cSample, hadNode := c.nodeSamplesLocked(key)
		delete(c.nodes, key)
		if hadNode {
			retired = append(retired, retiredNode{pSample: pSample, cSample: cSample})
		}
		changed = true
		removed++
		c.logger.Info("node disappeared from etcd; removed from ring", "node", key)
	}

	if changed {
		c.stateVersion++
	} else {
		c.logger.Debug("etcd discovery sync checked", "discovered", len(discovered), "imported", imported, "removed", removed)
	}
	c.mu.Unlock()

	for _, r := range retired {
		c.powerTracker.RetireNode(c.bgCtx, now, r.pSample)
		c.costTracker.RetireNode(c.bgCtx, now, r.cSample)
	}
	return nil
}

// StartEtcdWatch launches a background goroutine watching worker node PUT/DELETE events
// in etcd for this controller's area and immediately reconciling membership via SyncNodes.
func (c *Controller) StartEtcdWatch() {
	watchEvents, err := registration.WatchAreaNodes(c.bgCtx, c.cfg.Area)
	if err != nil {
		c.logger.Warn("cannot start etcd node watch; membership will sync on ObserveRing", "err", err)
		return
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.bgCtx.Done():
				return
			case _, ok := <-watchEvents:
				if !ok {
					return
				}
				c.logger.Debug("node membership change detected via etcd watch")
				if err := c.SyncNodes(c.bgCtx); err != nil {
					c.logger.Warn("etcd sync after watch event failed", "err", err)
				}
			}
		}
	}()
}

// listRingNodesFromEtcd queries etcd for all worker nodes registered in c.cfg.Area
// and returns those belonging to c.cfg.RingID (matched by MachineTag, falling back to Arch).
func (c *Controller) listRingNodesFromEtcd() ([]registration.NodeRegistration, error) {
	nodes, err := registration.GetNodesInArea(c.cfg.Area, true, 0)
	if err != nil {
		return nil, err
	}

	matched := make([]registration.NodeRegistration, 0, len(nodes))
	for _, n := range nodes {
		tag := n.MachineTag
		if tag == "" {
			tag = n.Arch
		}
		if tag == c.cfg.RingID {
			matched = append(matched, n)
		}
	}
	return matched, nil
}

// ExecuteCommand validates, deduplicates (by command_id), and dispatches a scaling command.
// Non-HOLD actions execute asynchronously: this method returns ACCEPTED immediately and
// updates the stored command status as the operation progresses to COMPLETED or FAILED.
func (c *Controller) ExecuteCommand(ctx context.Context, cmd *infrascalerv1.ScalingCommand) (*infrascalerv1.ScalingResult, error) {
	if cmd == nil {
		return nil, fmt.Errorf("scaling command is required")
	}
	if cmd.CommandId == "" {
		return nil, fmt.Errorf("command_id is required")
	}

	cmdCopy := cloneCommand(cmd)
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	// Idempotency check: a retried command_id returns its existing receipt/status without re-executing.
	if existing, ok := c.commands[cmdCopy.CommandId]; ok {
		c.logger.Debug("duplicate scaling command; returning cached result",
			"cmd_id", cmdCopy.CommandId,
			"outcome", existing.Outcome.String(),
		)
		return cloneResult(existing), nil
	}

	// Reject commands addressed to a different ring rather than silently applying them here.
	if cmdCopy.RingId != "" && cmdCopy.RingId != c.cfg.RingID {
		reason := fmt.Sprintf("ring mismatch: got %q, controller manages %q", cmdCopy.RingId, c.cfg.RingID)
		c.logger.Warn("scaling command rejected", "cmd_id", cmdCopy.CommandId, "reason", reason)
		return c.storeRejectedLocked(cmdCopy, reason), nil
	}

	// Reject commands whose explicit deadline has already passed.
	if cmdCopy.DeadlineS > 0 && float64(now.UnixNano())/1e9 > cmdCopy.DeadlineS {
		c.logger.Warn("scaling command rejected", "cmd_id", cmdCopy.CommandId, "reason", "command deadline expired")
		return c.storeRejectedLocked(cmdCopy, "command deadline expired"), nil
	}

	c.advanceMetersLocked(now)

	switch cmdCopy.Action {
	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD:
		c.logger.Debug("scaling command HOLD acknowledged", "cmd_id", cmdCopy.CommandId)
		c.metrics.holdCount++
		c.metrics.lastAction = "HOLD"
		c.metrics.lastActionAt = now
		completedAt := float64(now.UnixNano()) / 1e9
		res := &infrascalerv1.ScalingResult{
			Command:      cmdCopy,
			Outcome:      infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED,
			CompletedAtS: &completedAt,
		}
		c.commands[cmdCopy.CommandId] = res
		return cloneResult(res), nil

	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT:
		if !c.cooldownReadyLocked(now) {
			c.logger.Debug("scale-out rejected", "cmd_id", cmdCopy.CommandId, "reason", "cooldown active")
			return c.storeRejectedLocked(cmdCopy, "cooldown active"), nil
		}
		if !c.canScaleOutLocked() {
			c.logger.Debug("scale-out rejected", "cmd_id", cmdCopy.CommandId, "reason", "no remaining quota")
			return c.storeRejectedLocked(cmdCopy, "no remaining quota"), nil
		}
		requested := max(1, int(cmdCopy.Count))
		return cloneResult(c.startScaleOutBatchLocked(cmdCopy, requested, now, true)), nil

	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN:
		if !c.cooldownReadyLocked(now) {
			c.logger.Debug("scale-in rejected", "cmd_id", cmdCopy.CommandId, "reason", "cooldown active")
			return c.storeRejectedLocked(cmdCopy, "cooldown active"), nil
		}
		if !c.canScaleInLocked() {
			c.logger.Debug("scale-in rejected", "cmd_id", cmdCopy.CommandId, "reason", "pool is already at min_nodes")
			return c.storeRejectedLocked(cmdCopy, "pool is already at min_nodes"), nil
		}
		requested := max(1, int(cmdCopy.Count))
		return cloneResult(c.startScaleInBatchLocked(cmdCopy, requested, now)), nil

	default:
		reason := fmt.Sprintf("unsupported scaling action: %v", cmdCopy.Action)
		c.logger.Warn("scaling command rejected", "cmd_id", cmdCopy.CommandId, "reason", reason)
		return c.storeRejectedLocked(cmdCopy, reason), nil
	}
}

// WakeRing handles a wake-on-demand request from the Load Balancer when a ring is at 0 nodes.
// It reuses the standard scale-out provisioning workflow while bypassing scaler cooldown,
// activates scaler cooldown (updating lastTransitionAt) once triggered, and acts as a no-op
// if a node is already READY or PROVISIONING.
func (c *Controller) WakeRing(_ context.Context, req *infrascalerv1.WakeRingRequest) (*infrascalerv1.ScalingResult, error) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	if req != nil && req.RingId != "" && req.RingId != c.cfg.RingID {
		reason := fmt.Sprintf("ring mismatch: got %q, controller manages %q", req.RingId, c.cfg.RingID)
		c.logger.Warn("wake-ring rejected", "reason", reason)
		return &infrascalerv1.ScalingResult{
			Outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
			Reason:  &reason,
		}, nil
	}

	c.advanceMetersLocked(now)

	readyCount, provCount, _, _ := c.countsLocked()
	if readyCount > 0 || provCount > 0 {
		c.logger.Debug("wake-ring no-op; ring already active", "ready", readyCount, "provisioning", provCount)
		completedAt := float64(now.UnixNano()) / 1e9
		return &infrascalerv1.ScalingResult{
			Outcome:      infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED,
			CompletedAtS: &completedAt,
		}, nil
	}
	if !c.canScaleOutLocked() {
		reason := "no remaining quota"
		c.logger.Warn("wake-ring rejected", "reason", reason)
		return &infrascalerv1.ScalingResult{
			Outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
			Reason:  &reason,
		}, nil
	}

	cmd := &infrascalerv1.ScalingCommand{
		CommandId: fmt.Sprintf("wake-%s-%d", c.cfg.RingID, now.UnixNano()),
		RingId:    c.cfg.RingID,
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
		Count:     1,
	}
	c.metrics.wakeCount++
	c.metrics.lastAction = "WAKE"
	c.metrics.lastActionAt = now
	c.logger.Info("wake-on-demand triggered", "cmd_id", cmd.CommandId)
	return cloneResult(c.startScaleOutBatchLocked(cmd, 1, now, true)), nil
}

// GetCommandStatus returns the latest recorded ScalingResult for commandID, if known.
func (c *Controller) GetCommandStatus(commandID string) (*infrascalerv1.ScalingResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res, ok := c.commands[commandID]
	if !ok {
		return nil, false
	}
	return cloneResult(res), true
}

// registerCommandLocked stores an ACCEPTED receipt for cmd and initializes its batch completion tracker.
func (c *Controller) registerCommandLocked(cmd *infrascalerv1.ScalingCommand, nodeNames []string) *infrascalerv1.ScalingResult {
	joined := strings.Join(nodeNames, ",")
	res := &infrascalerv1.ScalingResult{
		Command:  cmd,
		Outcome:  infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED,
		NodeName: &joined,
	}
	c.commands[cmd.CommandId] = res
	c.commandBatches[cmd.CommandId] = &commandBatchState{
		pending:   len(nodeNames),
		multiNode: len(nodeNames) > 1,
	}
	return res
}

// updateCommandOutcome updates the stored ScalingResult for commandID in place,
// aggregating completion across all sub-operations when a command targets multiple nodes.
func (c *Controller) updateCommandOutcome(commandID string, outcome infrascalerv1.CommandOutcome, reason, nodeName string, terminal bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	res, ok := c.commands[commandID]
	if !ok {
		return
	}
	batch, hasBatch := c.commandBatches[commandID]
	if !terminal {
		if res.Outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED {
			res.Outcome = outcome
		}
		if reason != "" {
			r := reason
			res.Reason = &r
		}
		if nodeName != "" && (!hasBatch || !batch.multiNode) {
			n := nodeName
			res.NodeName = &n
		}
		return
	}

	if hasBatch {
		batch.pending--
		if outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED {
			batch.failed++
			if batch.firstErr == "" {
				batch.firstErr = reason
			}
		} else {
			batch.succeeded++
		}
		if batch.pending > 0 {
			return
		}
		delete(c.commandBatches, commandID)
		if batch.succeeded > 0 {
			res.Outcome = infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED
			if batch.failed > 0 && batch.firstErr != "" {
				r := batch.firstErr
				res.Reason = &r
			}
		} else {
			res.Outcome = infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED
			if batch.firstErr != "" {
				r := batch.firstErr
				res.Reason = &r
			}
		}
	} else {
		res.Outcome = outcome
		if reason != "" {
			r := reason
			res.Reason = &r
		}
		if nodeName != "" {
			n := nodeName
			res.NodeName = &n
		}
	}

	completedAt := float64(time.Now().UnixNano()) / 1e9
	res.CompletedAtS = &completedAt
}

// storeRejectedLocked records and returns a REJECTED ScalingResult with reason.
func (c *Controller) storeRejectedLocked(cmd *infrascalerv1.ScalingCommand, reason string) *infrascalerv1.ScalingResult {
	c.metrics.rejectedCount++
	r := reason
	completedAt := float64(time.Now().UnixNano()) / 1e9
	res := &infrascalerv1.ScalingResult{
		Command:      cmd,
		Outcome:      infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
		Reason:       &r,
		CompletedAtS: &completedAt,
	}
	c.commands[cmd.CommandId] = res
	return cloneResult(res)
}

// countsLocked returns the current capacity in equivalent weight units of
// ready, provisioning, draining, and standby nodes.
func (c *Controller) countsLocked() (ready, provisioning, draining, standby int) {
	for _, n := range c.nodes {
		w := n.Flavor.Weight
		switch n.State {
		case NodeStateReady:
			ready += w
		case NodeStateProvisioning:
			provisioning += w
		case NodeStateDraining:
			draining += w
		case NodeStateStandby:
			standby += w
		}
	}
	return ready, provisioning, draining, standby
}

// weightedUtilizationLocked computes capacity-weighted CPU and memory utilization across READY nodes.
func (c *Controller) weightedUtilizationLocked() (float64, float64) {
	var totalCPU, usedCPU float64
	var totalMem, usedMem int64

	for _, n := range c.nodes {
		if n.State != NodeStateReady {
			continue
		}
		totalCPU += n.TotalCPUs
		usedCPU += n.LastUsedCPU
		totalMem += n.TotalMemMB
		usedMem += n.LastUsedMemMB
	}

	avgCPU := 0.0
	if totalCPU > 0 {
		avgCPU = clamp01(usedCPU / totalCPU)
	}
	avgMem := 0.0
	if totalMem > 0 {
		avgMem = clamp01(float64(usedMem) / float64(totalMem))
	}
	return avgCPU, avgMem
}

// remainingQuotaLocked returns the number of nodes that can still be provisioned.
func (c *Controller) remainingQuotaLocked() int {
	ready, provisioning, draining, standby := c.countsLocked()
	allocated := ready + provisioning + draining + standby
	if allocated >= c.cfg.MaxNodes {
		return 0
	}
	return c.cfg.MaxNodes - allocated
}

// cooldownReadyLocked reports whether enough time has elapsed since the last transition.
func (c *Controller) cooldownReadyLocked(now time.Time) bool {
	if c.cfg.Cooldown <= 0 || c.lastTransitionAt.IsZero() {
		return true
	}
	return now.Sub(c.lastTransitionAt) >= c.cfg.Cooldown
}

// nextNodeNameLocked generates a deterministic, unique worker name within the ring.
func (c *Controller) nextNodeNameLocked() string {
	for {
		c.nextNodeSeq++
		candidate := fmt.Sprintf("%s-%s-%d", c.cfg.Area, c.cfg.RingID, c.nextNodeSeq)
		if _, exists := c.nodes[candidate]; !exists {
			return candidate
		}
	}
}

// nodeSamplesLocked builds power and cost samples for a single managed node.
func (c *Controller) nodeSamplesLocked(nodeName string) (power.NodeSample, cost.NodeSample, bool) {
	n, ok := c.nodes[nodeName]
	if !ok {
		return power.NodeSample{}, cost.NodeSample{}, false
	}
	return power.NodeSample{
		NodeName:   n.Ref.NodeName,
		RingID:     c.cfg.RingID,
		ProviderID: n.Ref.ProviderID,
		APIURL:     n.Ref.APIURL,
		State:      power.NodeState(n.State),
		CPUUtil:    n.LastCPUUtil,
		MemUtil:    n.LastMemUtil,
	}, cost.NodeSample{
		NodeName:   n.Ref.NodeName,
		RingID:     c.cfg.RingID,
		ProviderID: n.Ref.ProviderID,
		State:      cost.NodeState(n.State),
	}, true
}

// snapshotPowerSamplesLocked builds a slice of power.NodeSample for all currently managed nodes.
func (c *Controller) snapshotPowerSamplesLocked() []power.NodeSample {
	samples := make([]power.NodeSample, 0, len(c.nodes))
	for _, n := range c.nodes {
		samples = append(samples, power.NodeSample{
			NodeName:   n.Ref.NodeName,
			RingID:     c.cfg.RingID,
			ProviderID: n.Ref.ProviderID,
			APIURL:     n.Ref.APIURL,
			State:      power.NodeState(n.State),
			CPUUtil:    n.LastCPUUtil,
			MemUtil:    n.LastMemUtil,
		})
	}
	return samples
}

// snapshotCostSamplesLocked builds a slice of cost.NodeSample for all currently managed nodes.
func (c *Controller) snapshotCostSamplesLocked() []cost.NodeSample {
	samples := make([]cost.NodeSample, 0, len(c.nodes))
	for _, n := range c.nodes {
		samples = append(samples, cost.NodeSample{
			NodeName:   n.Ref.NodeName,
			RingID:     c.cfg.RingID,
			ProviderID: n.Ref.ProviderID,
			State:      cost.NodeState(n.State),
		})
	}
	return samples
}

// advanceMetersLocked notifies the per-node PowerTracker and CostTracker up to now.
func (c *Controller) advanceMetersLocked(now time.Time) {
	c.powerTracker.Advance(now, c.snapshotPowerSamplesLocked())
	c.costTracker.Advance(now, c.snapshotCostSamplesLocked())
}

// clamp01 restricts a utilization ratio to the closed interval [0.0, 1.0].
func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// cloneCommand returns a deep copy of a Protobuf ScalingCommand.
func cloneCommand(cmd *infrascalerv1.ScalingCommand) *infrascalerv1.ScalingCommand {
	return proto.Clone(cmd).(*infrascalerv1.ScalingCommand)
}

// cloneResult returns a deep copy of a Protobuf ScalingResult.
func cloneResult(res *infrascalerv1.ScalingResult) *infrascalerv1.ScalingResult {
	return proto.Clone(res).(*infrascalerv1.ScalingResult)
}
