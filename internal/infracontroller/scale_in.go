package infracontroller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"time"

	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// canScaleInLocked reports whether the ring has READY nodes above MinNodes.
func (c *Controller) canScaleInLocked() bool {
	ready, _, _, _ := c.countsLocked()
	return ready > c.cfg.MinNodes
}

// shouldSuspendOnScaleInLocked decides whether a drained node should be suspended into STANDBY
// instead of terminated.
// TODO: replace this simple heuristic with a more sophisticated policy that considers cost and power metrics.
func (c *Controller) shouldSuspendOnScaleInLocked() bool {
	if c.standbyProvider == nil {
		return false
	}
	_, _, _, standby := c.countsLocked()
	return standby < c.cfg.MaxStandbyNodes
}

// selectScaleInCandidateLocked picks the READY node to consolidate deterministically:
// 1. lowest in-flight count
// 2. lowest CPU utilization
// 3. lowest memory utilization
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

// startScaleInLocked chooses whether to suspend candidate into STANDBY or terminate it after drain.
func (c *Controller) startScaleInLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time) *infrascalerv1.ScalingResult {
	if c.shouldSuspendOnScaleInLocked() {
		return c.startSuspendNodeLocked(cmd, candidate, now)
	}
	return c.startTerminateNodeLocked(cmd, candidate, now)
}

// startSuspendNodeLocked transitions candidate to DRAINING and launches drain + STANDBY suspension.
func (c *Controller) startSuspendNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time) *infrascalerv1.ScalingResult {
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
	go c.runSuspendNode(cmd, nodeRef)
	return res
}

// startTerminateNodeLocked transitions candidate to DRAINING and launches drain + termination.
func (c *Controller) startTerminateNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time) *infrascalerv1.ScalingResult {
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
	go c.runTerminateNode(cmd, nodeRef)
	return res
}

// runSuspendNode drains ref and suspends it into STANDBY (falling back to termination if suspend fails).
func (c *Controller) runSuspendNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)
	c.drainNode(ref)

	suspCtx, suspCancel := context.WithTimeout(c.bgCtx, 15*time.Second)
	err := c.standbyProvider.SuspendNode(suspCtx, ref)
	suspCancel()
	if err != nil {
		log.Printf("[InfraController][%s] suspend failed for %s (%v); falling back to terminate", c.cfg.RingID, ref.NodeName, err)
		c.terminateDrainedNode(cmd, ref)
		return
	}

	now := time.Now()
	c.mu.Lock()
	c.advanceMetersLocked(now)
	if n, ok := c.nodes[ref.NodeName]; ok {
		n.State = NodeStateStandby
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
	c.mu.Unlock()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", ref.NodeName, true)
	log.Printf("[InfraController][%s] scale-in suspended node %s to STANDBY", c.cfg.RingID, ref.NodeName)
}

// expireStandbyNode terminates a node that has remained in STANDBY past StandbyTimeout.
func (c *Controller) expireStandbyNode(nodeName string) {
	c.mu.Lock()
	n, ok := c.nodes[nodeName]
	if !ok || n.State != NodeStateStandby {
		c.mu.Unlock()
		return
	}
	n.standbyTimer = nil
	n.State = NodeStateDraining
	ref := n.Ref
	c.stateVersion++
	c.wg.Add(1)
	c.mu.Unlock()

	defer c.wg.Done()

	termCtx, termCancel := context.WithTimeout(c.bgCtx, 30*time.Second)
	err := c.provider.TerminateNode(termCtx, ref)
	termCancel()
	if err != nil {
		log.Printf("[InfraController][%s] standby timeout terminate failed for %s: %v", c.cfg.RingID, ref.NodeName, err)
		return
	}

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
	log.Printf("[InfraController][%s] standby timeout expired for node %s; terminated", c.cfg.RingID, ref.NodeName)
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
	termCtx, termCancel := context.WithTimeout(c.bgCtx, 30*time.Second)
	defer termCancel()
	if err := c.provider.TerminateNode(termCtx, ref); err != nil {
		log.Printf("[InfraController][%s] terminate failed for %s: %v", c.cfg.RingID, ref.NodeName, err)
		c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED, fmt.Sprintf("terminate failed: %v", err), ref.NodeName, true)
		return
	}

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

// drainNode triggers graceful drain on ref if its HTTP API URL is known.
func (c *Controller) drainNode(ref provider.NodeRef) {
	if ref.APIURL == "" {
		return
	}
	drainCtx, drainCancel := context.WithTimeout(c.bgCtx, c.cfg.DrainTimeout)
	defer drainCancel()
	if err := c.triggerAndAwaitDrain(drainCtx, ref.APIURL); err != nil {
		log.Printf("[InfraController][%s] drain warning for %s: %v", c.cfg.RingID, ref.NodeName, err)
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
