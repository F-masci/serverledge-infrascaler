package infracontroller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/peer"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
)

// canScaleInLocked reports whether at least one READY node can be removed without dropping below MinNodes.
func (c *Controller) canScaleInLocked() bool {
	ready, _, _, _ := c.countsLocked()
	for _, n := range c.nodes {
		if n.State == NodeStateReady && ready-n.Flavor.Weight >= c.cfg.MinNodes {
			return true
		}
	}
	return false
}

// shouldSuspendOnScaleInLocked decides whether a drained node should be suspended into STANDBY
// instead of terminated, respecting MaxStandbyNodes in capacity units (including concurrent drains).
func (c *Controller) shouldSuspendOnScaleInLocked(candidate *managedNode) bool {
	if c.standbyProvider == nil {
		return false
	}
	_, _, _, standbyCap := c.countsLocked()
	pendingStandbyCap := 0
	for _, n := range c.nodes {
		if n.State == NodeStateDraining && n.SuspendOnDrain {
			pendingStandbyCap += n.Flavor.Weight
		}
	}
	futureStandbyCap := standbyCap + pendingStandbyCap + candidate.Flavor.Weight
	return futureStandbyCap <= c.cfg.MaxStandbyNodes
}

// startScaleInBatchLocked drains and suspends/terminates up to requested READY nodes
// under a single command receipt, applying cooldown only once for the batch.
func (c *Controller) startScaleInBatchLocked(cmd *infrascalerv1.ScalingCommand, requested int, now time.Time) *infrascalerv1.ScalingResult {
	nodeNames := make([]string, 0, requested)
	launchers := make([]func(), 0, requested)

	for i := 0; i < requested; i++ {
		if !c.canScaleInLocked() {
			break
		}
		candidate := c.selectScaleInCandidateLocked()
		if candidate == nil {
			break
		}
		nodeName, launch := c.prepareScaleInNodeLocked(cmd, candidate, now, i == 0)
		nodeNames = append(nodeNames, nodeName)
		launchers = append(launchers, launch)
	}
	if len(nodeNames) == 0 {
		c.logger.Debug("scale-in rejected", "cmd_id", cmd.CommandId, "reason", "no eligible ready node for scale-in")
		return c.storeRejectedLocked(cmd, "no eligible ready node for scale-in", false)
	}

	c.logger.Info("scale-in accepted",
		"cmd_id", cmd.CommandId,
		"requested", requested,
		"scheduled", len(nodeNames),
		"nodes", strings.Join(nodeNames, ","),
	)

	res := c.registerCommandLocked(cmd, nodeNames, now, false)
	for _, launch := range launchers {
		c.wg.Add(1)
		go launch()
	}
	return res
}

// prepareScaleInNodeLocked chooses whether to suspend or terminate candidate after drain
// and returns its node name and async runner.
func (c *Controller) prepareScaleInNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time, updateCooldown bool) (string, func()) {
	if c.shouldSuspendOnScaleInLocked(candidate) {
		return c.prepareSuspendNodeLocked(cmd, candidate, now, updateCooldown)
	}
	return c.prepareTerminateNodeLocked(cmd, candidate, now, updateCooldown)
}

// prepareSuspendNodeLocked transitions candidate to DRAINING (marked for STANDBY) and returns its async runner.
func (c *Controller) prepareSuspendNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time, updateCooldown bool) (string, func()) {
	candidate.State = NodeStateDraining
	candidate.DrainStartedAt = now
	candidate.SuspendOnDrain = true
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	nodeRef := candidate.Ref
	c.logger.Debug("scheduled node suspend to standby", "cmd_id", cmd.CommandId, "node", nodeRef.NodeName, "flavor", candidate.Flavor.Name)
	return nodeRef.NodeName, func() { c.runSuspendNode(cmd, nodeRef) }
}

// prepareTerminateNodeLocked transitions candidate to DRAINING (marked for termination) and returns its async runner.
func (c *Controller) prepareTerminateNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time, updateCooldown bool) (string, func()) {
	candidate.State = NodeStateDraining
	candidate.DrainStartedAt = now
	candidate.SuspendOnDrain = false
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	nodeRef := candidate.Ref
	c.logger.Debug("scheduled node termination", "cmd_id", cmd.CommandId, "node", nodeRef.NodeName, "flavor", candidate.Flavor.Name)
	return nodeRef.NodeName, func() { c.runTerminateNode(cmd, nodeRef) }
}

// runSuspendNode drains ref and suspends it into STANDBY (falling back to termination if suspend fails).
func (c *Controller) runSuspendNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)
	c.drainNode(ref)

	suspCtx, suspCancel := context.WithTimeout(c.bgCtx, 15*time.Second)
	begin := time.Now()
	err := c.standbyProvider.SuspendNode(suspCtx, ref)
	c.recordStage("suspend", begin, err)
	suspCancel()
	if err != nil {
		c.logger.Warn("suspend failed; falling back to terminate", "cmd_id", cmd.CommandId, "node", ref.NodeName, "err", err)
		c.terminateDrainedNode(cmd, ref)
		return
	}

	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	if n, ok := c.nodes[ref.NodeName]; ok {
		c.metrics.Record("scale_in", now.Sub(n.DrainStartedAt))
		n.LastSample = time.Time{}
		n.State = NodeStateStandby
		n.SuspendOnDrain = false
		n.StandbyStartedAt = now
		n.LastCPUUtil = 0
		n.LastMemUtil = 0
		n.LastInFlight = 0
		if n.standbyTimer != nil {
			n.standbyTimer.Stop()
		}
		if c.cfg.StandbyTimeout > 0 {
			nodeName := ref.NodeName
			n.standbyTimer = time.AfterFunc(c.cfg.StandbyTimeout, func() {
				c.expireStandbyNode(nodeName)
			})
		}
		c.stateVersion++
	}
	c.metrics.ScaleInSuspended++
	c.mu.Unlock()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", ref.NodeName, true)
	c.logger.Info("scale-in suspended node to standby", "cmd_id", cmd.CommandId, "node", ref.NodeName, "standby_timeout", c.cfg.StandbyTimeout)
}

// expireStandbyNode terminates a node that has remained in STANDBY past StandbyTimeout.
func (c *Controller) expireStandbyNode(nodeName string) {
	c.mu.Lock()
	n, ok := c.nodes[nodeName]
	if !ok || n.State != NodeStateStandby {
		c.mu.Unlock()
		return
	}
	c.metrics.Record("standby", time.Since(n.StandbyStartedAt))
	n.standbyTimer = nil
	n.DrainStartedAt = time.Now()
	n.State = NodeStateDraining
	ref := n.Ref
	c.stateVersion++
	c.wg.Add(1)
	c.mu.Unlock()

	defer c.wg.Done()

	termCtx, termCancel := context.WithTimeout(c.bgCtx, c.cfg.TerminationTimeout)
	begin := time.Now()
	err := c.provider.TerminateNode(termCtx, ref)
	c.recordStage("terminate", begin, err)
	termCancel()
	if err != nil {
		c.logger.Error("standby timeout terminate failed", "node", ref.NodeName, "err", err)
		return
	}

	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	pSample, cSample, hadNode := c.nodeSamplesLocked(ref.NodeName)
	delete(c.nodes, ref.NodeName)
	c.metrics.StandbyExpired++
	c.stateVersion++
	c.mu.Unlock()
	if hadNode {
		c.powerTracker.RetireNode(c.bgCtx, now, pSample)
		c.costTracker.RetireNode(c.bgCtx, now, cSample)
	}
	c.logger.Info("standby timeout expired; node terminated", "node", ref.NodeName)
}

// runTerminateNode drains ref and terminates it permanently via the configured NodeProvider.
func (c *Controller) runTerminateNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)
	c.drainNode(ref)
	c.terminateDrainedNode(cmd, ref)
}

// terminateDrainedNode terminates an already drained node, retires its meters, and releases its quota.
func (c *Controller) terminateDrainedNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	startedAt := time.Now()
	termCtx, termCancel := context.WithTimeout(c.bgCtx, c.cfg.TerminationTimeout)
	defer termCancel()
	if err := c.provider.TerminateNode(termCtx, ref); err != nil {
		c.mu.Lock()
		c.metrics.ScaleInFailed++
		c.metrics.Failure("terminate")
		c.mu.Unlock()
		c.logger.Error("node terminate failed", "cmd_id", cmd.CommandId, "node", ref.NodeName, "err", err)
		c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, fmt.Sprintf("terminate failed: %v", err), ref.NodeName, true)
		return
	}

	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	pSample, cSample, hadNode := c.nodeSamplesLocked(ref.NodeName)
	if n := c.nodes[ref.NodeName]; n != nil {
		c.metrics.Record("scale_in", now.Sub(n.DrainStartedAt))
	}
	c.metrics.Record("terminate", now.Sub(startedAt))
	delete(c.nodes, ref.NodeName)
	c.metrics.ScaleInTerminated++
	c.stateVersion++
	c.mu.Unlock()
	if hadNode {
		c.powerTracker.RetireNode(c.bgCtx, now, pSample)
		c.costTracker.RetireNode(c.bgCtx, now, cSample)
	}

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", ref.NodeName, true)
	c.logger.Info("scale-in completed; node terminated", "cmd_id", cmd.CommandId, "node", ref.NodeName, "duration", time.Since(startedAt))
}

// drainNode triggers graceful drain on ref if its HTTP API URL is known.
func (c *Controller) drainNode(ref provider.NodeRef) {
	if ref.APIURL == "" {
		c.logger.Debug("skipping drain; node has no known API URL", "node", ref.NodeName)
		return
	}
	startedAt := time.Now()
	c.logger.Debug("draining node", "node", ref.NodeName, "api_url", ref.APIURL, "timeout", c.cfg.DrainTimeout)
	drainCtx, drainCancel := context.WithTimeout(c.bgCtx, c.cfg.DrainTimeout)
	defer drainCancel()
	err := c.triggerAndAwaitDrain(drainCtx, ref.APIURL)
	c.recordStage("drain", startedAt, err)
	if err != nil {
		c.logger.Warn("drain completed with warning", "node", ref.NodeName, "elapsed", time.Since(startedAt), "err", err)
		return
	}
	c.logger.Debug("node drained", "node", ref.NodeName, "duration", time.Since(startedAt))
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

	status, err := peer.FetchWorkerStatus(ctx, c.httpClient, apiURL)
	if err != nil {
		return false, err
	}
	return status.InFlightRequests == 0, nil
}
