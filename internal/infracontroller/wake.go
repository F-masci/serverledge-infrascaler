package infracontroller

import (
	"context"
	"fmt"
	"time"

	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
)

// WakeRing handles a wake-on-demand request from the Load Balancer when a ring is at 0 nodes.
// It reuses the standard scale-out provisioning workflow while bypassing scaler cooldown,
// activates scaler cooldown (updating lastTransitionAt) once triggered, and acts as a no-op
// if a node is already READY or PROVISIONING.
func (c *Controller) WakeRing(_ context.Context, req *infrascalerv1.WakeRingRequest) (*infrascalerv1.ScalingResult, error) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.metrics.WakeRequests++

	if req != nil && req.RingId != "" && req.RingId != c.cfg.RingID {
		reason := fmt.Sprintf("ring mismatch: got %q, controller manages %q", req.RingId, c.cfg.RingID)
		c.metrics.WakeRejected++
		c.logger.Warn("wake-ring rejected", "reason", reason)
		return &infrascalerv1.ScalingResult{
			Outcome: infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED,
			Reason:  &reason,
		}, nil
	}

	c.advanceMetersLocked(now)

	readyCount, provCount, _, _ := c.countsLocked()
	if readyCount > 0 || provCount > 0 {
		c.metrics.WakeNoop++
		c.logger.Debug("wake-ring no-op; ring already active", "ready", readyCount, "provisioning", provCount)
		completedAt := float64(now.UnixNano()) / 1e9
		return &infrascalerv1.ScalingResult{
			Outcome:      infrascalerv1.CommandOutcome_COMMAND_OUTCOME_COMPLETED,
			CompletedAtS: &completedAt,
		}, nil
	}
	if !c.canScaleOutLocked() {
		reason := "no remaining quota"
		c.metrics.WakeRejected++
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
	c.logger.Info("wake-on-demand triggered", "cmd_id", cmd.CommandId)
	return cloneResult(c.startScaleOutBatchLocked(cmd, 1, now, true)), nil
}
