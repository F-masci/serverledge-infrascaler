package infracontroller

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
)

// canScaleOutLocked reports whether the ring can either resume a fitting STANDBY node
// or provision at least the smallest configured flavor within RemainingQuota.
func (c *Controller) canScaleOutLocked() bool {
	ready, provisioning, _, _ := c.countsLocked()
	if c.standbyProvider != nil {
		headroom := c.cfg.MaxNodes - (ready + provisioning)
		for _, n := range c.nodes {
			if n.State == NodeStateStandby && n.Flavor.Weight <= headroom {
				return true
			}
		}
	}
	return c.remainingQuotaLocked() >= c.cfg.Flavors[0].Weight
}

// startScaleOutBatchLocked starts up to requested scale-out operations (resume from STANDBY or cold provision)
// under a single command receipt, applying cooldown only once for the batch.
func (c *Controller) startScaleOutBatchLocked(cmd *infrascalerv1.ScalingCommand, requested int, now time.Time, isWake bool) *infrascalerv1.ScalingResult {
	nodeNames := make([]string, 0, requested)
	launchers := make([]func(), 0, requested)

	for i := 0; i < requested; i++ {
		if !c.canScaleOutLocked() {
			break
		}
		nodeName, launch, ok := c.prepareScaleOutNodeLocked(cmd, now, i == 0, isWake)
		if !ok {
			break
		}
		nodeNames = append(nodeNames, nodeName)
		launchers = append(launchers, launch)
	}
	if len(nodeNames) == 0 {
		c.logger.Debug("scale-out rejected", "cmd_id", cmd.CommandId, "reason", "no flavor fits remaining quota")
		return c.storeRejectedLocked(cmd, "no flavor fits remaining quota", isWake)
	}

	c.logger.Info("scale-out accepted",
		"cmd_id", cmd.CommandId,
		"requested", requested,
		"scheduled", len(nodeNames),
		"nodes", strings.Join(nodeNames, ","),
	)

	res := c.registerCommandLocked(cmd, nodeNames, now, isWake)
	for _, launch := range launchers {
		c.wg.Add(1)
		go launch()
	}
	return res
}

// prepareScaleOutNodeLocked reserves a single STANDBY resume or cold-boot node and returns its async launcher.
func (c *Controller) prepareScaleOutNodeLocked(cmd *infrascalerv1.ScalingCommand, now time.Time, updateCooldown, isWake bool) (string, func(), bool) {
	ctx := c.buildScaleOutContextLocked(isWake)
	if standbySnaps := c.standbySnapshotsLocked(); len(standbySnaps) > 0 {
		if name, ok := c.flavorSelector.SelectStandbyResume(ctx, standbySnaps); ok {
			if candidate, exists := c.nodes[name]; exists && candidate.State == NodeStateStandby {
				nodeName, launch := c.prepareResumeNodeLocked(cmd, candidate, now, updateCooldown)
				return nodeName, launch, true
			}
		}
	}
	selectedFlavor, ok := c.flavorSelector.SelectScaleOutFlavor(ctx)
	if !ok {
		return "", nil, false
	}
	nodeName, launch := c.prepareProvisionNodeLocked(cmd, selectedFlavor, now, updateCooldown)
	return nodeName, launch, true
}

// prepareResumeNodeLocked transitions a STANDBY node to PROVISIONING and returns its async resume runner.
func (c *Controller) prepareResumeNodeLocked(cmd *infrascalerv1.ScalingCommand, candidate *managedNode, now time.Time, updateCooldown bool) (string, func()) {
	if candidate.standbyTimer != nil {
		candidate.standbyTimer.Stop()
		candidate.standbyTimer = nil
	}
	c.metrics.Record("standby", now.Sub(candidate.StandbyStartedAt))
	c.metrics.Select(c.flavorKey(candidate.Flavor.Name))
	candidate.State = NodeStateProvisioning
	candidate.ProvisionStartedAt = now
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	ref := candidate.Ref
	c.logger.Debug("scheduled standby node resume", "cmd_id", cmd.CommandId, "node", ref.NodeName, "flavor", candidate.Flavor.Name)
	return ref.NodeName, func() { c.runResumeNode(cmd, ref) }
}

// prepareProvisionNodeLocked reserves quota for a new node of f in PROVISIONING state and returns its async boot runner.
func (c *Controller) prepareProvisionNodeLocked(cmd *infrascalerv1.ScalingCommand, f flavor.NodeFlavor, now time.Time, updateCooldown bool) (string, func()) {
	nodeName := c.nextNodeNameLocked()
	c.metrics.Select(c.flavorKey(f.Name))
	c.nodes[nodeName] = &managedNode{
		Ref:                provider.NodeRef{NodeName: nodeName},
		Flavor:             f,
		State:              NodeStateProvisioning,
		ProvisionStartedAt: now,
		TotalCPUs:          f.CPUs,
		TotalMemMB:         f.MemoryMB,
	}
	c.registerFlavorMetersLocked(nodeName, f)
	if updateCooldown {
		c.lastTransitionAt = now
	}
	c.stateVersion++

	c.logger.Debug("scheduled cold node provision",
		"cmd_id", cmd.CommandId,
		"node", nodeName,
		"flavor", f.Name,
		"cpus", f.CPUs,
		"memory_mb", f.MemoryMB,
		"weight", f.Weight,
	)
	return nodeName, func() { c.runScaleOut(cmd, nodeName, f) }
}

// runScaleOut executes the asynchronous provisioning workflow for a single node.
func (c *Controller) runScaleOut(cmd *infrascalerv1.ScalingCommand, nodeName string, f flavor.NodeFlavor) {
	defer c.wg.Done()
	startedAt := time.Now()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", nodeName, false)

	bootCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.BootTimeout)
	defer cancel()

	spec := provider.ProvisionSpec{
		NodeName:    nodeName,
		Area:        c.cfg.Area,
		RingID:      c.cfg.RingID,
		Arch:        c.cfg.Arch,
		Flavor:      f.Name,
		MemoryMB:    f.MemoryMB,
		CPUs:        f.CPUs,
		Weight:      f.Weight,
		EtcdAddress: c.cfg.EtcdAddress,
	}

	c.logger.Debug("provisioning node via provider", "cmd_id", cmd.CommandId, "node", nodeName, "flavor", f.Name)
	providerStart := time.Now()
	ref, err := c.provider.ProvisionNode(bootCtx, spec)
	if err != nil {
		if ref.ProviderID != "" {
			c.cleanupFailedBoot(ref)
		}
		c.logger.Error("scale-out provision failed", "cmd_id", cmd.CommandId, "node", nodeName, "err", err)
		c.removeNodeAndMarkFailed(cmd.CommandId, nodeName, fmt.Sprintf("provision failed: %v", err))
		return
	}
	if ref.NodeName == "" {
		ref.NodeName = nodeName
	}

	c.recordStage("provision", providerStart, nil)
	// Store the provider ID as soon as provisioning succeeds so cleanup can terminate it if boot times out.
	c.mu.Lock()
	if n, ok := c.nodes[nodeName]; ok {
		n.Ref.ProviderID = ref.ProviderID
		if ref.APIURL != "" {
			n.Ref.APIURL = ref.APIURL
		}
	}
	c.mu.Unlock()

	c.logger.Debug("node provisioned; waiting for etcd registration",
		"cmd_id", cmd.CommandId,
		"node", nodeName,
		"provider_id", ref.ProviderID,
		"boot_timeout", c.cfg.BootTimeout,
	)

	registrationStart := time.Now()
	apiURL, err := c.waitForNodeRegistration(bootCtx, nodeName)
	if err != nil {
		c.logger.Error("scale-out boot timeout/error", "cmd_id", cmd.CommandId, "node", nodeName, "elapsed", time.Since(startedAt), "err", err)
		c.cleanupFailedBoot(ref)
		c.removeNodeAndMarkFailed(cmd.CommandId, nodeName, fmt.Sprintf("node did not become ready: %v", err))
		return
	}

	c.recordStage("registration", registrationStart, nil)
	c.promoteNodeReady(cmd.CommandId, nodeName, apiURL)
	c.logger.Info("scale-out completed",
		"cmd_id", cmd.CommandId,
		"node", nodeName,
		"flavor", f.Name,
		"api_url", apiURL,
		"duration", time.Since(startedAt),
	)
}

// cleanupFailedBoot gives the provider a fresh deadline after the boot context expired.
func (c *Controller) cleanupFailedBoot(ref provider.NodeRef) {
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.TerminationTimeout)
	defer cancel()
	if err := c.provider.TerminateNode(ctx, ref); err != nil {
		c.logger.Error("failed to release worker after boot failure", "node", ref.NodeName, "provider_id", ref.ProviderID, "err", err)
	}
}

// runResumeNode executes the fast-resume workflow for a STANDBY node.
func (c *Controller) runResumeNode(cmd *infrascalerv1.ScalingCommand, ref provider.NodeRef) {
	defer c.wg.Done()
	startedAt := time.Now()

	c.updateCommandOutcome(cmd.CommandId, infrascalerv1.CommandOutcome_COMMAND_OUTCOME_IN_PROGRESS, "", ref.NodeName, false)

	bootCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.BootTimeout)
	defer cancel()

	c.logger.Debug("resuming standby node", "cmd_id", cmd.CommandId, "node", ref.NodeName, "provider_id", ref.ProviderID)
	if err := c.standbyProvider.ResumeNode(bootCtx, ref); err != nil {
		c.logger.Error("standby resume failed", "cmd_id", cmd.CommandId, "node", ref.NodeName, "err", err)
		c.cleanupFailedBoot(ref)
		c.removeNodeAndMarkFailed(cmd.CommandId, ref.NodeName, fmt.Sprintf("resume failed: %v", err))
		return
	}

	if ref.APIURL != "" {
		if err := c.triggerNodeResume(bootCtx, ref.APIURL); err != nil {
			c.logger.Warn("POST /resume failed after unpause", "cmd_id", cmd.CommandId, "node", ref.NodeName, "api_url", ref.APIURL, "err", err)
		}
	}

	registrationStart := time.Now()
	apiURL, err := c.waitForNodeRegistration(bootCtx, ref.NodeName)
	if err != nil {
		c.logger.Error("standby resume registration timeout/error", "cmd_id", cmd.CommandId, "node", ref.NodeName, "elapsed", time.Since(startedAt), "err", err)
		c.cleanupFailedBoot(ref)
		c.removeNodeAndMarkFailed(cmd.CommandId, ref.NodeName, fmt.Sprintf("resumed node did not become ready: %v", err))
		return
	}

	c.recordStage("registration", registrationStart, nil)
	c.promoteNodeReady(cmd.CommandId, ref.NodeName, apiURL)
	c.logger.Info("standby resume completed",
		"cmd_id", cmd.CommandId,
		"node", ref.NodeName,
		"api_url", apiURL,
		"duration", time.Since(startedAt),
	)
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
		c.metrics.ScaleOut(c.flavorKey(n.Flavor.Name), now.Sub(n.ProvisionStartedAt), !n.StandbyStartedAt.IsZero(), true)
		n.StandbyStartedAt = time.Time{}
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
	if n := c.nodes[nodeName]; n != nil {
		c.metrics.ScaleOut(c.flavorKey(n.Flavor.Name), 0, false, false)
	}
	c.metrics.Failure(failureCategory(reason))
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
