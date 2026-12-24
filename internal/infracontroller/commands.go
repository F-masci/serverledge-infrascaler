package infracontroller

import (
	"context"
	"fmt"
	"strings"
	"time"

	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	icstats "github.com/serverledge-faas/serverledge/internal/stats/infracontroller"
	"google.golang.org/protobuf/proto"
)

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
		c.metrics.Duplicates++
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
		return c.storeRejectedLocked(cmdCopy, reason, false), nil
	}

	if cmdCopy.CheckStateVersion && cmdCopy.StateVersion != c.stateVersion {
		return c.storeRejectedLocked(cmdCopy, "stale state version", false), nil
	}

	// Reject commands whose explicit deadline has already passed.
	if cmdCopy.DeadlineS > 0 && float64(now.UnixNano())/1e9 > cmdCopy.DeadlineS {
		c.logger.Warn("scaling command rejected", "cmd_id", cmdCopy.CommandId, "reason", "command deadline expired")
		return c.storeRejectedLocked(cmdCopy, "command deadline expired", false), nil
	}

	c.advanceMetersLocked(now)

	switch cmdCopy.Action {
	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_HOLD:
		c.logger.Debug("scaling command HOLD acknowledged", "cmd_id", cmdCopy.CommandId)
		event := commandEvent(cmdCopy, now, false)
		c.metrics.Accept(event)
		event.Finished = now
		c.metrics.Finish(event, false)
		c.retainLocked(cmdCopy.CommandId)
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
			return c.storeRejectedLocked(cmdCopy, "cooldown active", false), nil
		}
		if !c.canScaleOutLocked() {
			c.logger.Debug("scale-out rejected", "cmd_id", cmdCopy.CommandId, "reason", "no remaining quota")
			return c.storeRejectedLocked(cmdCopy, "no remaining quota", false), nil
		}
		requested := max(1, int(cmdCopy.Count))
		return cloneResult(c.startScaleOutBatchLocked(cmdCopy, requested, now, false)), nil

	case infrascalerv1.ScalingActionKind_SCALING_ACTION_KIND_SCALE_IN:
		if !c.cooldownReadyLocked(now) {
			c.logger.Debug("scale-in rejected", "cmd_id", cmdCopy.CommandId, "reason", "cooldown active")
			return c.storeRejectedLocked(cmdCopy, "cooldown active", false), nil
		}
		if !c.canScaleInLocked() {
			c.logger.Debug("scale-in rejected", "cmd_id", cmdCopy.CommandId, "reason", "pool is already at min_nodes")
			return c.storeRejectedLocked(cmdCopy, "pool is already at min_nodes", false), nil
		}
		requested := max(1, int(cmdCopy.Count))
		return cloneResult(c.startScaleInBatchLocked(cmdCopy, requested, now)), nil

	default:
		reason := fmt.Sprintf("unsupported scaling action: %v", cmdCopy.Action)
		c.logger.Warn("scaling command rejected", "cmd_id", cmdCopy.CommandId, "reason", reason)
		return c.storeRejectedLocked(cmdCopy, reason, false), nil
	}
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
func (c *Controller) registerCommandLocked(cmd *infrascalerv1.ScalingCommand, nodeNames []string, now time.Time, wake bool) *infrascalerv1.ScalingResult {
	joined := strings.Join(nodeNames, ",")
	res := &infrascalerv1.ScalingResult{
		Command:   cmd,
		Outcome:   infrascalerv1.CommandOutcome_COMMAND_OUTCOME_ACCEPTED,
		NodeName:  &joined,
		Scheduled: proto.Int32(int32(len(nodeNames))),
	}
	c.commands[cmd.CommandId] = res
	event := commandEvent(cmd, now, wake)
	event.Scheduled = len(nodeNames)
	c.metrics.Accept(event)
	c.commandBatches[cmd.CommandId] = &commandBatchState{
		event:     event,
		resumed:   wake && !c.nodes[nodeNames[0]].StandbyStartedAt.IsZero(),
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
		res.Succeeded = proto.Int32(int32(batch.succeeded))
		res.Failed = proto.Int32(int32(batch.failed))
		batch.event.Finished = time.Now()
		batch.event.Succeeded, batch.event.Failed = batch.succeeded, batch.failed
		if batch.firstErr != "" {
			batch.event.Reason = failureCategory(batch.firstErr)
		}
		c.metrics.Finish(batch.event, batch.resumed)
		c.retainLocked(commandID)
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
func (c *Controller) storeRejectedLocked(cmd *infrascalerv1.ScalingCommand, reason string, wake bool) *infrascalerv1.ScalingResult {
	event := commandEvent(cmd, time.Now(), wake)
	event.Finished = event.Started
	event.Result = "rejected"
	event.Reason = failureCategory(reason)
	c.metrics.Finish(event, false)
	c.retainLocked(cmd.CommandId)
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

// cloneCommand returns a deep copy of a Protobuf ScalingCommand.
func cloneCommand(cmd *infrascalerv1.ScalingCommand) *infrascalerv1.ScalingCommand {
	return proto.Clone(cmd).(*infrascalerv1.ScalingCommand)
}

// cloneResult returns a deep copy of a Protobuf ScalingResult.
func cloneResult(res *infrascalerv1.ScalingResult) *infrascalerv1.ScalingResult {
	return proto.Clone(res).(*infrascalerv1.ScalingResult)
}

// Only terminal receipts enter the FIFO. In-progress operations always retain
// their idempotency key and remain available to GetCommandStatus.
func (c *Controller) retainLocked(id string) {
	limit := c.cfg.CommandHistoryLimit
	if limit == 0 {
		return
	}
	if len(c.terminalIDs) < limit {
		c.terminalIDs = append(c.terminalIDs, id)
		return
	}
	delete(c.commands, c.terminalIDs[c.nextTerminal])
	c.metrics.Evicted++
	c.terminalIDs[c.nextTerminal] = id
	c.nextTerminal = (c.nextTerminal + 1) % limit
}

func commandEvent(cmd *infrascalerv1.ScalingCommand, now time.Time, wake bool) icstats.Command {
	e := icstats.Command{
		ID:      cmd.CommandId,
		Action:  strings.TrimPrefix(cmd.Action.String(), "SCALING_ACTION_KIND_"),
		Started: now,
		Origin:  "scaler",
	}
	if wake {
		e.Origin = "wake"
	}
	if e.Action == "SCALE_IN" || e.Action == "SCALE_OUT" {
		e.Requested = max(1, int(cmd.Count))
	}
	return e
}

// Provider error text may include addresses or identifiers. Only publish bounded categories.
func failureCategory(reason string) string {
	prefix, _, _ := strings.Cut(reason, ":")
	switch prefix {
	case "stale state version":
		return "stale_version"
	case "ring mismatch":
		return "ring_mismatch"
	case "command deadline expired":
		return "deadline"
	case "no remaining quota":
		return "quota"
	case "pool is already at min_nodes":
		return "minimum_capacity"
	case "cooldown active":
		return "cooldown"
	case "no flavor fits remaining quota":
		return "no_flavor"
	case "no eligible ready node for scale-in":
		return "no_candidate"
	case "unsupported scaling action":
		return "unsupported_action"
	case "provision failed":
		return "provision"
	case "resume failed":
		return "resume"
	case "node did not become ready", "resumed node did not become ready":
		if strings.HasSuffix(reason, context.DeadlineExceeded.Error()) {
			return "registration_timeout"
		}
		return "registration"
	case "terminate failed":
		return "terminate"
	default:
		return "other"
	}
}
