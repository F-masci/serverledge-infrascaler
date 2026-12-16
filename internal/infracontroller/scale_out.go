package infracontroller

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
)

// canScaleOutLocked reports whether the ring can either resume a STANDBY node or provision a new one.
func (c *Controller) canScaleOutLocked() bool {
	ready, provisioning, draining, standby := c.countsLocked()
	if c.standbyProvider != nil && standby > 0 {
		return ready+provisioning < c.cfg.MaxNodes
	}
	return ready+provisioning+draining < c.cfg.MaxNodes
}

// selectStandbyCandidateLocked picks a deterministic STANDBY node to resume on scale-out.
func (c *Controller) selectStandbyCandidateLocked() *managedNode {
	if c.standbyProvider == nil {
		return nil
	}
	var best *managedNode
	for _, n := range c.nodes {
		if n.State == NodeStateStandby {
			if best == nil || n.Ref.NodeName < best.Ref.NodeName {
				best = n
			}
		}
	}
	return best
}

// startScaleOutLocked resumes a STANDBY node if available, or reserves
// quota for a new node in PROVISIONING state and launches cold-boot provisioning.
// TODO: consider cost and power metrics when deciding whether to resume or provision.
func (c *Controller) startScaleOutLocked(cmd *infrascalerv1.ScalingCommand, now time.Time, updateCooldown bool) *infrascalerv1.ScalingResult {
	if candidate := c.selectStandbyCandidateLocked(); candidate != nil {
		return c.startResumeNodeLocked(cmd, candidate, now, updateCooldown)
	}
	return c.startProvisionNodeLocked(cmd, now, updateCooldown)
}

// startResumeNodeLocked transitions a STANDBY node to PROVISIONING and launches fast resume.
func (c *Controller) startResumeNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time, updateCooldown bool) *infrascalerv1.ScalingResult {
	if candidate.standbyTimer != nil {
		candidate.standbyTimer.Stop()
		candidate.standbyTimer = nil
	}
	candidate.State = NodeStateProvisioning
	candidate.ProvisionStartedAt = now
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	nodeName := candidate.Ref.NodeName
	res := &infrascalerv1.ScalingResult{
		Command:  cmd,
		Outcome:  infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED,
		NodeName: &nodeName,
	}
	c.commands[cmd.CommandId] = res
	c.wg.Add(1)
	go c.runResumeNode(cmd, candidate.Ref)
	return res
}

// startProvisionNodeLocked reserves quota for a new node in PROVISIONING state and launches cold boot.
func (c *Controller) startProvisionNodeLocked(cmd *infrascalerv1.ScalingCommand, now time.Time, updateCooldown bool) *infrascalerv1.ScalingResult {
	nodeName := c.nextNodeNameLocked()
	c.nodes[nodeName] = &managedNode{
		Ref:                provider.NodeRef{NodeName: nodeName},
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

// runScaleOut executes the asynchronous provisioning workflow for a single node.
func (c *Controller) runScaleOut(cmd *infrascalerv1.ScalingCommand, nodeName string) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", nodeName, false)

	bootCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.BootTimeout)
	defer cancel()

	spec := provider.ProvisionSpec{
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

	apiURL, err := c.waitForNodeRegistration(bootCtx, nodeName)
	if err != nil {
		log.Printf("[InfraController][%s] scale-out boot timeout/error for %s: %v", c.cfg.RingID, nodeName, err)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = c.provider.TerminateNode(cleanupCtx, ref)
		cleanupCancel()
		c.removeNodeAndMarkFailed(cmd.CommandId, nodeName, fmt.Sprintf("node did not become ready: %v", err))
		return
	}

	c.promoteNodeReady(cmd.CommandId, nodeName, apiURL)
	log.Printf("[InfraController][%s] scale-out completed for node %s (%s)", c.cfg.RingID, nodeName, apiURL)
}

// runResumeNode executes the fast-resume workflow for a STANDBY node.
func (c *Controller) runResumeNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	defer c.wg.Done()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)

	bootCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.BootTimeout)
	defer cancel()

	if err := c.standbyProvider.ResumeNode(bootCtx, ref); err != nil {
		log.Printf("[InfraController][%s] standby resume failed for %s: %v", c.cfg.RingID, ref.NodeName, err)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = c.provider.TerminateNode(cleanupCtx, ref)
		cleanupCancel()
		c.removeNodeAndMarkFailed(cmd.CommandId, ref.NodeName, fmt.Sprintf("resume failed: %v", err))
		return
	}

	if ref.APIURL != "" {
		if err := c.triggerNodeResume(bootCtx, ref.APIURL); err != nil {
			log.Printf("[InfraController][%s] POST /resume warning for %s: %v", c.cfg.RingID, ref.NodeName, err)
		}
	}

	apiURL, err := c.waitForNodeRegistration(bootCtx, ref.NodeName)
	if err != nil {
		log.Printf("[InfraController][%s] standby resume registration timeout/error for %s: %v", c.cfg.RingID, ref.NodeName, err)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = c.provider.TerminateNode(cleanupCtx, ref)
		cleanupCancel()
		c.removeNodeAndMarkFailed(cmd.CommandId, ref.NodeName, fmt.Sprintf("resumed node did not become ready: %v", err))
		return
	}

	c.promoteNodeReady(cmd.CommandId, ref.NodeName, apiURL)
	log.Printf("[InfraController][%s] standby resume completed for node %s (%s)", c.cfg.RingID, ref.NodeName, apiURL)
}

// triggerNodeResume calls POST /resume on an unpaused worker with brief retries so it
// exits draining mode and re-registers in etcd.
func (c *Controller) triggerNodeResume(ctx context.Context, apiURL string) error {
	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL+"/resume", nil)
		if err != nil {
			return err
		}
		resp, err := c.httpClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			lastErr = fmt.Errorf("POST /resume returned status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return lastErr
}

// promoteNodeReady transitions nodeName to READY and marks commandID as COMPLETED.
func (c *Controller) promoteNodeReady(commandID, nodeName, apiURL string) {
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

	c.updateCommandOutcome(commandID, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED, "", nodeName, true)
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
