package mab

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/logging"
)

const linUCBObservabilityEnv = "SERVERLEDGE_LINUCB_OBSERVABILITY"

const linUCBObservabilityPrefix = "[LINUCB_OBSERVABILITY]"

// linUCBObservabilityEnabled keeps the additional LinUCB experiment logging
// completely opt-in.
//
// Accepted values:
//
//	1, true, yes, on
//
// When disabled, the helper returns immediately and the normal MAB behaviour
// remains unchanged.
func linUCBObservabilityEnabled() bool {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(linUCBObservabilityEnv)))

	switch value {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// formatLinUCBContext returns a deterministic representation of the complete
// ring-level memory-utilization snapshot used for the routing decision.
//
// The keys are sorted so experiment logs are reproducible and easy to parse.
func formatLinUCBContext(ctx *Context) string {
	if ctx == nil || ctx.ArchMemUsage == nil {
		return ""
	}

	arms := make([]string, 0, len(ctx.ArchMemUsage))

	for arm := range ctx.ArchMemUsage {
		arms = append(arms, arm)
	}

	sort.Strings(arms)

	values := make([]string, 0, len(arms))

	for _, arm := range arms {
		values = append(values, fmt.Sprintf("%s=%.6f", arm, ctx.ArchMemUsage[arm]))
	}

	return strings.Join(values, ",")
}

// linUCBContextHasArm reports whether the decision snapshot explicitly
// contained an utilization value for the requested arm.
//
// This is kept separate from armUtilization because armUtilization deliberately
// maps missing telemetry to zero. For experiment auditing we also want to know
// whether zero was an actual observation or the fallback for missing context.
func linUCBContextHasArm(ctx *Context, arm string) bool {
	if ctx == nil || ctx.ArchMemUsage == nil || arm == "" {
		return false
	}

	_, ok := ctx.ArchMemUsage[arm]

	return ok
}

// logLinUCBRequestObservation records one complete request-level observation.
//
// It deliberately does not modify the LinUCB model and does not calculate a
// second reward. The event only records:
//   - the context snapshot used at decision time;
//   - the selected and actual execution arms;
//   - the execution measurements returned by the node.
//
// Reward values can therefore be reconstructed independently from the recorded
// measurements without coupling experimental logging to the reward formula.
func logLinUCBRequestObservation(policy BanditType, decision DecisionRecord, feedback ExecutionFeedback) {
	if !linUCBObservabilityEnabled() {
		return
	}

	if policy != LinUCB {
		return
	}

	contextPresent := decision.Context != nil && decision.Context.ArchMemUsage != nil

	selectedContextPresent := linUCBContextHasArm(decision.Context, decision.SelectedArm)
	executionContextPresent := linUCBContextHasArm(decision.Context, decision.ExecutionArm)

	// These are the exact utilization values LinUCB would use after applying
	// the existing missing-context and clamping semantics.
	selectedUtilization := armUtilization(decision.Context, decision.SelectedArm)
	executionUtilization := armUtilization(decision.Context, decision.ExecutionArm)

	logging.L().Info(linUCBObservabilityPrefix,
		"event", "request_observation",
		"request_id", decision.RequestID,
		"policy", policy,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
		"execution_arm", decision.ExecutionArm,
		"fallback", decision.Fallback,
		"fallback_reason", decision.FallbackReason,
		"context_present", contextPresent,
		"context", formatLinUCBContext(decision.Context),
		"selected_context_present", selectedContextPresent,
		"selected_utilization", selectedUtilization,
		"execution_context_present", executionContextPresent,
		"execution_utilization", executionUtilization,
		"duration_ms", feedback.DurationMs,
		"response_time_ms", feedback.ResponseTimeMs,
		"init_time_ms", feedback.InitTimeMs,
		"queueing_time_ms", feedback.QueueingTimeMs,
		"offload_latency_ms", feedback.OffloadLatencyMs,
		"warm_start", feedback.IsWarmStart,
		"node_name", feedback.NodeName,
		"execution_node", feedback.ExecutionNode,
	)
}
