package infracontroller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"google.golang.org/protobuf/proto"
)

// managedNode holds the controller's live lifecycle and utilization state for a single node.
type managedNode struct {
	Ref                NodeRef
	State              NodeState
	ProvisionStartedAt time.Time
	ReadyAt            time.Time
	DrainStartedAt     time.Time
	LastCPUUtil        float64
	LastMemUtil        float64
	LastInFlight       int64
}

// Controller manages scaling, lifecycle transitions, quotas, idempotent command
// tracking, and observations for a single homogeneous ring (machine_tag).
type Controller struct {
	mu           sync.Mutex
	cfg          Config
	provider     NodeProvider
	powerTracker *power.Tracker
	costTracker  *cost.Tracker
	httpClient   *http.Client

	nodes        map[string]*managedNode
	commands     map[string]*infrascalerv1.ScalingResult
	stateVersion int64

	lastTransitionAt time.Time
	nextNodeSeq      uint64

	// bgCtx is canceled when Close() is called so in-flight background operations stop cleanly.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup
}

// NewController validates cfg and initializes a new per-ring Infra Controller.
func NewController(cfg Config, provider NodeProvider) (*Controller, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid infra controller config: %w", err)
	}
	if provider == nil {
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

	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Controller{
		cfg:          cfg,
		provider:     provider,
		powerTracker: powerTracker,
		costTracker:  costTracker,
		httpClient:   &http.Client{Timeout: defaultHTTPTimeout},
		nodes:        make(map[string]*managedNode),
		commands:     make(map[string]*infrascalerv1.ScalingResult),
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
	}, nil
}

// PowerTracker returns the per-node power meter tracker managed by this controller.
func (c *Controller) PowerTracker() *power.Tracker {
	return c.powerTracker
}

// CostTracker returns the per-node monetary cost meter tracker managed by this controller.
func (c *Controller) CostTracker() *cost.Tracker {
	return c.costTracker
}

// Close cancels background scaling goroutines and waits for them to finish.
func (c *Controller) Close() {
	c.bgCancel()
	c.wg.Wait()
}

// SyncInitialNodes discovers already-registered worker nodes in etcd for this ring
// and imports them into the controller's state machine as READY.
func (c *Controller) SyncInitialNodes(_ context.Context) error {
	discovered, err := c.listRingNodesFromEtcd()
	if err != nil {
		return err
	}

	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	c.advanceMetersLocked(now)
	changed := false
	for _, n := range discovered {
		apiURL := n.APIUrl()
		if existing, ok := c.nodes[n.Key]; ok {
			// Refresh endpoint URL if it changed while keeping the tracked lifecycle state.
			if apiURL != "" {
				existing.Ref.APIURL = apiURL
			}
			continue
		}
		c.nodes[n.Key] = &managedNode{
			Ref: NodeRef{
				NodeName: n.Key,
				APIURL:   apiURL,
			},
			State:   NodeStateReady,
			ReadyAt: now,
		}
		changed = true
	}
	if changed {
		c.stateVersion++
	}
	return nil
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
		return cloneResult(existing), nil
	}

	// Reject commands addressed to a different ring rather than silently applying them here.
	if cmdCopy.RingId != "" && cmdCopy.RingId != c.cfg.RingID {
		return c.storeRejectedLocked(cmdCopy, fmt.Sprintf("ring mismatch: got %q, controller manages %q", cmdCopy.RingId, c.cfg.RingID)), nil
	}

	// Reject commands whose explicit deadline has already passed.
	if cmdCopy.DeadlineS > 0 && float64(now.UnixNano())/1e9 > cmdCopy.DeadlineS {
		return c.storeRejectedLocked(cmdCopy, "command deadline expired"), nil
	}

	c.advanceMetersLocked(now)

	switch cmdCopy.Action {
	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD:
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
			return c.storeRejectedLocked(cmdCopy, "cooldown active"), nil
		}
		if c.remainingQuotaLocked() <= 0 {
			return c.storeRejectedLocked(cmdCopy, "no remaining quota"), nil
		}
		return cloneResult(c.startScaleOutLocked(cmdCopy, now, true)), nil

	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN:
		if !c.cooldownReadyLocked(now) {
			return c.storeRejectedLocked(cmdCopy, "cooldown active"), nil
		}
		readyCount, _, _ := c.countsLocked()
		if readyCount <= c.cfg.MinNodes {
			return c.storeRejectedLocked(cmdCopy, "pool is already at min_nodes"), nil
		}
		candidate := c.selectScaleInCandidateLocked()
		if candidate == nil {
			return c.storeRejectedLocked(cmdCopy, "no eligible ready node for scale-in"), nil
		}
		return cloneResult(c.startScaleInLocked(cmdCopy, candidate, now)), nil

	default:
		return c.storeRejectedLocked(cmdCopy, fmt.Sprintf("unsupported scaling action: %v", cmdCopy.Action)), nil
	}
}

// WakeRing handles a wake-on-demand request from the Load Balancer when a ring is at 0 nodes.
// It reuses the standard scale-out provisioning workflow while bypassing scaler cooldown,
// leaving lastTransitionAt untouched, and acting as a no-op if a node is already READY or PROVISIONING.
func (c *Controller) WakeRing(_ context.Context, req *infrascalerv1.WakeRingRequest) (*infrascalerv1.ScalingResult, error) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	if req != nil && req.RingId != "" && req.RingId != c.cfg.RingID {
		reason := fmt.Sprintf("ring mismatch: got %q, controller manages %q", req.RingId, c.cfg.RingID)
		return &infrascalerv1.ScalingResult{
			Outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
			Reason:  &reason,
		}, nil
	}

	c.advanceMetersLocked(now)

	readyCount, provCount, _ := c.countsLocked()
	if readyCount > 0 || provCount > 0 {
		completedAt := float64(now.UnixNano()) / 1e9
		return &infrascalerv1.ScalingResult{
			Outcome:      infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED,
			CompletedAtS: &completedAt,
		}, nil
	}
	if c.remainingQuotaLocked() <= 0 {
		reason := "no remaining quota"
		return &infrascalerv1.ScalingResult{
			Outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
			Reason:  &reason,
		}, nil
	}

	cmd := &infrascalerv1.ScalingCommand{
		CommandId: fmt.Sprintf("wake-%s-%d", c.cfg.RingID, now.UnixNano()),
		RingId:    c.cfg.RingID,
		Action:    infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_OUT,
	}
	return cloneResult(c.startScaleOutLocked(cmd, now, false)), nil
}

// startScaleOutLocked reserves quota for a new node in PROVISIONING state and launches runScaleOut.
func (c *Controller) startScaleOutLocked(cmd *infrascalerv1.ScalingCommand, now time.Time, updateCooldown bool) *infrascalerv1.ScalingResult {
	nodeName := c.nextNodeNameLocked()
	c.nodes[nodeName] = &managedNode{
		Ref:                NodeRef{NodeName: nodeName},
		State:              NodeStateProvisioning,
		ProvisionStartedAt: now,
	}
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	res := &infrascalerv1.ScalingResult{
		Command:  cmd,
		Outcome:  infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED,
		NodeName: &nodeName,
	}
	c.commands[cmd.CommandId] = res
	c.wg.Add(1)
	go c.runScaleOut(cmd, nodeName)
	return res
}

// startScaleInLocked transitions candidate to DRAINING and launches runScaleIn.
func (c *Controller) startScaleInLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time) *infrascalerv1.ScalingResult {
	candidate.State = NodeStateDraining
	candidate.DrainStartedAt = now
	nodeRef := candidate.Ref
	c.lastTransitionAt = now
	c.stateVersion++

	selectedName := nodeRef.NodeName
	res := &infrascalerv1.ScalingResult{
		Command:  cmd,
		Outcome:  infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED,
		NodeName: &selectedName,
	}
	c.commands[cmd.CommandId] = res
	c.wg.Add(1)
	go c.runScaleIn(cmd, nodeRef)
	return res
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

// runScaleOut executes the asynchronous provisioning workflow for a single node:
// ProvisionNode -> wait for registry appearance -> promote to READY (or cleanup on failure).
func (c *Controller) runScaleOut(cmd *infrascalerv1.ScalingCommand, nodeName string) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", nodeName, false)

	bootCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.BootTimeout)
	defer cancel()

	spec := ProvisionSpec{
		NodeName:    nodeName,
		Area:        c.cfg.Area,
		RingID:      c.cfg.RingID,
		Arch:        c.cfg.Arch,
		MemoryMB:    c.cfg.NodeMemoryMB,
		CPUs:        c.cfg.NodeCPUs,
		EtcdAddress: c.cfg.EtcdAddress,
	}

	ref, err := c.provider.ProvisionNode(bootCtx, spec)
	if err != nil {
		log.Printf("[InfraController][%s] scale-out provision failed for %s: %v", c.cfg.RingID, nodeName, err)
		c.removeNodeAndMarkFailed(cmd.CommandId, nodeName, fmt.Sprintf("provision failed: %v", err))
		return
	}
	if ref.NodeName == "" {
		ref.NodeName = nodeName
	}

	// Store the provider ID as soon as provisioning succeeds so cleanup can terminate it if boot times out.
	c.mu.Lock()
	if n, ok := c.nodes[nodeName]; ok {
		n.Ref.ProviderID = ref.ProviderID
		if ref.APIURL != "" {
			n.Ref.APIURL = ref.APIURL
		}
	}
	c.mu.Unlock()

	// Wait until the new node registers in discovery and becomes visible in the ring.
	apiURL, err := c.waitForNodeRegistration(bootCtx, nodeName)
	if err != nil {
		log.Printf("[InfraController][%s] scale-out boot timeout/error for %s: %v", c.cfg.RingID, nodeName, err)
		// Best-effort cleanup so a stuck container/VM does not leak resources.
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = c.provider.TerminateNode(cleanupCtx, ref)
		cleanupCancel()
		c.removeNodeAndMarkFailed(cmd.CommandId, nodeName, fmt.Sprintf("node did not become ready: %v", err))
		return
	}

	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	if n, ok := c.nodes[nodeName]; ok {
		n.State = NodeStateReady
		n.ReadyAt = now
		if apiURL != "" {
			n.Ref.APIURL = apiURL
		}
		c.stateVersion++
	}
	c.mu.Unlock()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", nodeName, true)
	log.Printf("[InfraController][%s] scale-out completed for node %s (%s)", c.cfg.RingID, nodeName, apiURL)
}

// runScaleIn executes the asynchronous consolidation workflow for a single node:
// POST /drain -> poll until in_flight == 0 (or drain timeout) -> TerminateNode -> release quota.
func (c *Controller) runScaleIn(cmd *infrascalerv1.ScalingCommand, ref NodeRef) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)

	// Trigger graceful drain on the node if we have its HTTP API URL.
	if ref.APIURL != "" {
		drainCtx, drainCancel := context.WithTimeout(c.bgCtx, c.cfg.DrainTimeout)
		if err := c.triggerAndAwaitDrain(drainCtx, ref.APIURL); err != nil {
			log.Printf("[InfraController][%s] drain warning for %s: %v", c.cfg.RingID, ref.NodeName, err)
		}
		drainCancel()
	}

	// Terminate the underlying resource via the configured NodeProvider.
	termCtx, termCancel := context.WithTimeout(c.bgCtx, 30*time.Second)
	defer termCancel()
	if err := c.provider.TerminateNode(termCtx, ref); err != nil {
		log.Printf("[InfraController][%s] terminate failed for %s: %v", c.cfg.RingID, ref.NodeName, err)
		c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, fmt.Sprintf("terminate failed: %v", err), ref.NodeName, true)
		return
	}

	// Remove node from managed state to release its quota slot.
	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	pSample, cSample, hadNode := c.nodeSamplesLocked(ref.NodeName)
	delete(c.nodes, ref.NodeName)
	c.stateVersion++
	c.mu.Unlock()
	if hadNode {
		c.powerTracker.RetireNode(c.bgCtx, now, pSample)
		c.costTracker.RetireNode(c.bgCtx, now, cSample)
	}

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", ref.NodeName, true)
	log.Printf("[InfraController][%s] scale-in completed for node %s", c.cfg.RingID, ref.NodeName)
}

// waitForNodeRegistration polls etcd until nodeName appears in the ring or ctx expires.
func (c *Controller) waitForNodeRegistration(ctx context.Context, nodeName string) (string, error) {
	ticker := time.NewTicker(c.cfg.DrainPollInterval)
	defer ticker.Stop()

	for {
		discovered, err := c.listRingNodesFromEtcd()
		if err == nil {
			for _, n := range discovered {
				if n.Key == nodeName {
					return n.APIUrl(), nil
				}
			}
		}

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

// triggerAndAwaitDrain sends POST /drain to apiURL and polls GET /drain until
// no in-flight requests remain or ctx is canceled.
func (c *Controller) triggerAndAwaitDrain(ctx context.Context, apiURL string) error {
	reqBody, _ := json.Marshal(api.DrainRequest{
		TimeoutSeconds: int(c.cfg.DrainTimeout.Seconds()),
		Shutdown:       false,
	})
	postReq, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL+"/drain", bytes.NewReader(reqBody))
	if err != nil {
		return err
	}
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(postReq)
	if err != nil {
		return fmt.Errorf("POST /drain failed: %w", err)
	}
	var drainResp api.DrainResponse
	decodeErr := json.NewDecoder(resp.Body).Decode(&drainResp)
	_ = resp.Body.Close()
	if decodeErr == nil && drainResp.Drained {
		return nil
	}

	ticker := time.NewTicker(c.cfg.DrainPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			drained, err := c.checkNodeDrained(ctx, apiURL)
			if err == nil && drained {
				return nil
			}
		}
	}
}

// checkNodeDrained queries GET /drain (or falls back to GET /status) to check whether
// a draining node has finished all in-flight requests.
func (c *Controller) checkNodeDrained(ctx context.Context, apiURL string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL+"/drain", nil)
	if err != nil {
		return false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusOK {
		var drainResp api.DrainResponse
		if err := json.NewDecoder(resp.Body).Decode(&drainResp); err == nil {
			return drainResp.Drained || drainResp.InFlightRequests == 0, nil
		}
	}

	status, err := registration.FetchNodeStatus(ctx, c.httpClient, apiURL)
	if err != nil {
		return false, err
	}
	return status.InFlightRequests == 0, nil
}

// removeNodeAndMarkFailed removes a failed provisioning node to release its quota
// and marks the associated command as FAILED.
func (c *Controller) removeNodeAndMarkFailed(commandID, nodeName, reason string) {
	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	pSample, cSample, hadNode := c.nodeSamplesLocked(nodeName)
	delete(c.nodes, nodeName)
	c.stateVersion++
	c.mu.Unlock()
	if hadNode {
		c.powerTracker.RetireNode(c.bgCtx, now, pSample)
		c.costTracker.RetireNode(c.bgCtx, now, cSample)
	}

	c.updateCommandOutcome(commandID, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, reason, nodeName, true)
}

// updateCommandOutcome updates the stored ScalingResult for commandID in place.
func (c *Controller) updateCommandOutcome(commandID string, outcome infrascalerv1.CommandOutcome, reason, nodeName string, terminal bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	res, ok := c.commands[commandID]
	if !ok {
		return
	}
	res.Outcome = outcome
	if reason != "" {
		r := reason
		res.Reason = &r
	}
	if nodeName != "" {
		n := nodeName
		res.NodeName = &n
	}
	if terminal {
		completedAt := float64(time.Now().UnixNano()) / 1e9
		res.CompletedAtS = &completedAt
	}
}

// storeRejectedLocked records and returns a REJECTED ScalingResult with reason.
func (c *Controller) storeRejectedLocked(cmd *infrascalerv1.ScalingCommand, reason string) *infrascalerv1.ScalingResult {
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

// selectScaleInCandidateLocked picks the READY node to consolidate deterministically:
// lowest in-flight count, then lowest CPU utilization, then lowest memory utilization,
// breaking ties by lexicographical node name.
func (c *Controller) selectScaleInCandidateLocked() *managedNode {
	candidates := make([]*managedNode, 0, len(c.nodes))
	for _, n := range c.nodes {
		if n.State == NodeStateReady {
			candidates = append(candidates, n)
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.LastInFlight != b.LastInFlight {
			return a.LastInFlight < b.LastInFlight
		}
		if a.LastCPUUtil != b.LastCPUUtil {
			return a.LastCPUUtil < b.LastCPUUtil
		}
		if a.LastMemUtil != b.LastMemUtil {
			return a.LastMemUtil < b.LastMemUtil
		}
		return a.Ref.NodeName < b.Ref.NodeName
	})
	return candidates[0]
}

// countsLocked returns the current counts of ready, provisioning, draining nodes.
func (c *Controller) countsLocked() (ready, provisioning, draining int) {
	for _, n := range c.nodes {
		switch n.State {
		case NodeStateReady:
			ready++
		case NodeStateProvisioning:
			provisioning++
		case NodeStateDraining:
			draining++
		}
	}
	return ready, provisioning, draining
}

// remainingQuotaLocked returns max(0, max_nodes - (ready + provisioning + draining)).
func (c *Controller) remainingQuotaLocked() int {
	ready, provisioning, draining := c.countsLocked()
	allocated := ready + provisioning + draining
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
