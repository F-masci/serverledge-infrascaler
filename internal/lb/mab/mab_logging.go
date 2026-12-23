package mab

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/logging"
)

func nowMillis() int64 {
	return time.Now().UnixMilli()
}

func formatArmsFromMap[T any](arms map[string]T) string {
	keys := make([]string, 0, len(arms))
	for arm := range arms {
		keys = append(keys, arm)
	}

	sort.Strings(keys)

	return strings.Join(keys, ",")
}

func logMABArmAdded(policy string, arm string, functionName string, arms string) {
	logging.L().Info("[MAB]",
		"event", "arm_added",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"arms", "["+arms+"]",
	)
}

func logMABSelectArm(
	policy string,
	functionName string,
	selectedArm string,
	reason string,
	score float64,
	totalCounts int64,
	totalInFlight int64,
	arms string,
) {
	logging.L().Info("[MAB]",
		"event", "select_arm",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"selected_arm", selectedArm,
		"reason", reason,
		"score", score,
		"total_counts", totalCounts,
		"total_in_flight", totalInFlight,
		"effective_total_counts", totalCounts+totalInFlight,
		"arms", "["+arms+"]",
	)
}

func logMABUCB1ArmScore(
	policy string,
	functionName string,
	arm string,
	score float64,
	explorationBonus float64,
	count int64,
	inFlight int64,
	priorObservationWeight float64,
	effectiveCount float64,
	avgReward float64,
	totalCounts int64,
	totalInFlight int64,
	totalPriorObservationWeight float64,
	effectiveTotalCounts float64,
) {
	logging.L().Info("[MAB]",
		"event", "arm_score",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"score", score,
		"count", count,
		"in_flight", inFlight,
		"prior_observation_weight", priorObservationWeight,
		"effective_count", effectiveCount,
		"avg_reward", avgReward,
		"exploration_bonus", explorationBonus,
		"total_counts", totalCounts,
		"total_in_flight", totalInFlight,
		"total_prior_observation_weight", totalPriorObservationWeight,
		"effective_total_counts", effectiveTotalCounts,
		"contextual", false,
	)
}

func logMABUpdateReward(
	policy string,
	functionName string,
	arm string,
	durationMs float64,
	isWarmStart bool,
	reward float64,
	count int64,
	avgReward float64,
	totalCounts int64,
) {
	logging.L().Info("[MAB]",
		"event", "update_reward",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"duration_ms", durationMs,
		"warm_start", isWarmStart,
		"reward", reward,
		"count", count,
		"avg_reward", avgReward,
		"total_counts", totalCounts,
	)
}

func logMABSkipColdStart(
	policy string,
	functionName string,
	arm string,
	durationMs float64,
) {
	logging.L().Info("[MAB]",
		"event", "skip_cold_start",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"duration_ms", durationMs,
		"reason", "cold_start",
	)
}

func logMABContextualSelectArm(
	policy string,
	functionName string,
	selectedArm string,
	reason string,
	score float64,
	totalInFlight int64,
	arms string,
) {
	logging.L().Info("[MAB]",
		"event", "select_arm",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"selected_arm", selectedArm,
		"reason", reason,
		"score", score,
		"total_in_flight", totalInFlight,
		"arms", "["+arms+"]",
		"contextual", true,
	)
}

func logMABContextualUpdateReward(
	policy string,
	functionName string,
	arm string,
	durationMs float64,
	isWarmStart bool,
	utilization float64,
	reward float64,
) {
	logging.L().Info("[MAB]",
		"event", "update_reward",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"duration_ms", durationMs,
		"warm_start", isWarmStart,
		"utilization", utilization,
		"explicit_utilization_penalty", false,
		"reward", reward,
	)
}

func logMABContextualArmScore(
	policy string,
	functionName string,
	arm string,
	score float64,
	expectedReward float64,
	confidence float64,
	utilization float64,
	inFlight int64,
	totalInFlight int64,
) {
	logging.L().Info("[MAB]",
		"event", "arm_score",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"score", score,
		"expected_reward", expectedReward,
		"confidence", confidence,
		"contextual", true,
		"utilization", utilization,
		"explicit_utilization_penalty", false,
		"in_flight", inFlight,
		"total_in_flight", totalInFlight,
	)
}

func logMABInFlightChanged(
	policy string,
	functionName string,
	arm string,
	action string,
	inFlight int64,
	totalInFlight int64,
) {
	logging.L().Info("[MAB]",
		"event", "in_flight_changed",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"action", action,
		"in_flight", inFlight,
		"total_in_flight", totalInFlight,
	)
}

func logMABInFlightIgnored(
	policy string,
	functionName string,
	arm string,
	reason string,
) {
	logging.L().Info("[MAB]",
		"event", "in_flight_ignored",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"reason", reason,
	)
}

func logMABDecisionCreated(
	decision DecisionRecord,
) {
	logging.L().Info("[MAB]",
		"event", "decision_created",
		"ts", nowMillis(),
		"request_id", decision.RequestID,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
	)
}

func logMABDecisionPlanned(
	decision DecisionRecord,
) {
	logging.L().Info("[MAB]",
		"event", "decision_planned",
		"ts", nowMillis(),
		"request_id", decision.RequestID,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
		"execution_arm", decision.ExecutionArm,
		"fallback", decision.Fallback,
		"fallback_reason", decision.FallbackReason,
	)
}

func logMABDecisionResolved(
	decision DecisionRecord,
	stats DecisionStatsSnapshot,
) {
	logging.L().Info("[MAB]",
		"event", "decision_resolved",
		"ts", nowMillis(),
		"request_id", decision.RequestID,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
		"execution_arm", decision.ExecutionArm,
		"fallback", decision.Fallback,
		"fallback_reason", decision.FallbackReason,
		"direct_executions", stats.DirectExecutions,
		"fallback_executions", stats.FallbackExecutions,
		"cancelled_decisions", stats.CancelledDecisions,
	)
}

func logMABDecisionCancelled(
	decision DecisionRecord,
	reason string,
	stats DecisionStatsSnapshot,
	banditManagerAvailable bool,
) {
	logging.L().Info("[MAB]",
		"event", "decision_cancelled",
		"ts", nowMillis(),
		"request_id", decision.RequestID,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
		"execution_arm", decision.ExecutionArm,
		"fallback", decision.Fallback,
		"fallback_reason", decision.FallbackReason,
		"reason", reason,
		"direct_executions", stats.DirectExecutions,
		"fallback_executions", stats.FallbackExecutions,
		"cancelled_decisions", stats.CancelledDecisions,
		"bandit_manager_available", banditManagerAvailable,
	)
}

func logMABExecutionArmMismatch(
	decision DecisionRecord,
	observedExecutionArm string,
) {
	logging.L().Warn("[MAB]",
		"event", "execution_arm_mismatch",
		"ts", nowMillis(),
		"request_id", decision.RequestID,
		"function", decision.FunctionName,
		"selected_arm", decision.SelectedArm,
		"planned_execution_arm", decision.ExecutionArm,
		"observed_execution_arm", observedExecutionArm,
	)
}

func logMABSyntheticReward(
	policy string,
	functionName string,
	arm string,
	synthetic SyntheticReward,
	utilization float64,
	count int64,
	avgReward float64,
	totalCounts int64,
) {
	logging.L().Info("[MAB]",
		"event", "synthetic_reward",
		"ts", nowMillis(),
		"request_id", synthetic.RequestID,
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"reward", synthetic.Value,
		"reason", synthetic.Reason,
		"utilization", utilization,
		"count", count,
		"avg_reward", avgReward,
		"total_counts", totalCounts,
	)
}

func logMABRewardBreakdown(
	policy string,
	functionName string,
	arm string,
	durationMs float64,
	result RewardResult,
) {
	info :=
		ParseMachineTag(
			arm,
		)

	capabilities :=
		strings.Join(
			info.Capabilities,
			",",
		)

	logging.L().Info("[MAB]",
		"event", "reward_breakdown",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"base_tag", info.BaseTag,
		"architecture", info.Architecture,
		"specialization", info.Specialization,
		"capabilities", "["+capabilities+"]",
		"duration_ms", durationMs,
		"reward_mode", result.Mode,
		"reward_input", result.InputName,
		"reward_input_value", result.InputValue,
		"reward_input_unit", result.InputUnit,
		"final_reward", result.Value,
	)
}
func logMABExecutionTiming(
	policy string,
	functionName string,
	arm string,
	feedback ExecutionFeedback,
) {
	responseMinusDurationMs :=
		feedback.ResponseTimeMs -
			feedback.DurationMs

	logging.L().Info("[MAB]",
		"event", "execution_timing",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"node_name", feedback.NodeName,
		"execution_node", feedback.ExecutionNode,
		"warm_start", feedback.IsWarmStart,
		"response_time_ms", feedback.ResponseTimeMs,
		"duration_ms", feedback.DurationMs,
		"init_time_ms", feedback.InitTimeMs,
		"queueing_time_ms", feedback.QueueingTimeMs,
		"offload_latency_ms", feedback.OffloadLatencyMs,
		"response_minus_duration_ms", responseMinusDurationMs,
	)
}

func logMABUseColdStartSample(
	policy string,
	functionName string,
	arm string,
	durationMs float64,
) {
	logging.L().Info("[MAB]",
		"event", "use_cold_start_sample",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"duration_ms", durationMs,
		"mode", "execution",
		"reward_source", "configured_reward_mode",
	)
}

func logMABInvalidExecutionFeedback(
	policy string,
	functionName string,
	arm string,
	reason string,
	feedback ExecutionFeedback,
) {
	logging.L().Warn("[MAB]",
		"event", "invalid_execution_feedback",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"reason", reason,
		"warm_start", feedback.IsWarmStart,
		"duration_ms", feedback.DurationMs,
		"response_time_ms", feedback.ResponseTimeMs,
		"init_time_ms", feedback.InitTimeMs,
		"queueing_time_ms", feedback.QueueingTimeMs,
		"offload_latency_ms", feedback.OffloadLatencyMs,
	)
}

func logMABInvalidObservabilityMetric(
	policy string,
	functionName string,
	arm string,
	metric string,
	value float64,
) {
	logging.L().Warn("[MAB]",
		"event", "invalid_observability_metric",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"metric", metric,
		"value", value,
		"action", "continue_if_reward_feedback_valid",
	)
}

func logMABColdStartStats(
	policy string,
	functionName string,
	arm string,
	stats ColdStartStatsSnapshot,
) {
	logging.L().Info("[MAB]",
		"event", "cold_start_stats",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"total_invocations", stats.TotalInvocations,
		"cold_observed", stats.ColdObserved,
		"warm_observed", stats.WarmObserved,
		"cold_accepted", stats.ColdAccepted,
		"cold_skipped", stats.ColdSkipped,
		"invalid_feedback", stats.InvalidFeedback,
		"cold_duration_samples", stats.ColdDurationSamples,
		"warm_duration_samples", stats.WarmDurationSamples,
		"cold_init_time_samples", stats.ColdInitTimeSamples,
		"avg_cold_duration_ms", stats.AvgColdDurationMs,
		"avg_warm_duration_ms", stats.AvgWarmDurationMs,
		"avg_cold_init_time_ms", stats.AvgColdInitTimeMs,
	)
}

func logMABRuntimeTransfer(
	result RuntimeTransferResult,
) {
	logging.L().Info("[MAB]",
		"event", "runtime_transfer",
		"ts", nowMillis(),
		"target_function", result.TargetFunctionName,
		"donor_function", result.DonorFunctionName,
		"policy", string(result.Policy),
		"applied", result.Applied,
		"reason", result.Reason,
		"prior_has_prior", result.Prior.HasPrior,
		"source_real_observations", result.Prior.SourceRealObservationCount,
		"transferred_arms", result.Prior.TransferredArmCount,
		"skipped_arms", result.Prior.SkippedArmCount,
	)
}

func logMABSelectionRuntimeTransfer(
	result SelectionRuntimeTransferResult,
) {
	selectionReason := result.SelectionReason
	if selectionReason == "" {
		selectionReason = "none"
	}

	selectedDonor := result.SelectedDonorFunctionName
	if selectedDonor == "" {
		selectedDonor = "none"
	}

	runtimeReason := result.RuntimeReason
	if runtimeReason == "" {
		runtimeReason = "none"
	}

	logging.L().Info("[MAB]",
		"event", "selection_runtime_transfer",
		"ts", nowMillis(),
		"selection_run_id", result.SelectionRunID,
		"target_function", result.TargetFunctionName,
		"selection_status", result.SelectionStatus,
		"selection_reason", selectionReason,
		"selected_donor", selectedDonor,
		"selection_required_same_cluster", result.SelectionRequiredSameCluster,
		"transfer_attempted", result.TransferAttempted,
		"transfer_applied", result.TransferApplied,
		"runtime_reason", runtimeReason,
		"prior_has_prior", result.Prior.HasPrior,
		"source_real_observations", result.Prior.SourceRealObservationCount,
		"transferred_arms", result.Prior.TransferredArmCount,
		"skipped_arms", result.Prior.SkippedArmCount,
	)
}

func logMABKeplerEnergyFeedback(
	policy string,
	functionName string,
	arm string,
	energy *KeplerExecutionEnergyFeedback,
) {
	if energy == nil {
		return
	}

	if !energy.Available {
		logging.L().Info("[MAB]",
			"event", "kepler_energy_feedback",
			"ts", nowMillis(),
			"policy", policy,
			"function", functionName,
			"arm", arm,
			"available", false,
			"container_id", energy.ContainerID,
			"reason", energy.InvalidReason,
		)

		return
	}

	zones := make([]string, 0, len(energy.CPUJoulesByZone))
	for zone := range energy.CPUJoulesByZone {
		zones = append(zones, zone)
	}

	sort.Strings(zones)
	zoneValues := make([]string, 0, len(zones))

	for _, zone := range zones {
		zoneValues = append(zoneValues, fmt.Sprintf("%s=%.9f", zone, energy.CPUJoulesByZone[zone]))
	}

	logging.L().Info("[MAB]",
		"event", "kepler_energy_feedback",
		"ts", nowMillis(),
		"policy", policy,
		"function", functionName,
		"arm", arm,
		"available", true,
		"container_id", energy.ContainerID,
		"cpu_joules_by_zone", strings.Join(
			zoneValues,
			",",
		),
	)
}
