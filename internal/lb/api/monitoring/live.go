package monitoring

import (
	"sort"

	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/routing"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

// Expose forwarding and terminal outcomes for a ring or target.
func outcomes(o lbstats.Outcomes) map[string]any {
	return map[string]any{
		"forwarded_total":      o.Forwarded,
		"in_flight":            o.InFlight,
		"completed_total":      o.Completed,
		"rejected_total":       o.Rejected,
		"errors_total":         o.Errors,
		"cancelled_total":      o.Cancelled,
		"warm_starts_total":    o.Warm,
		"cold_starts_total":    o.Cold,
		"async_accepted_total": o.Async,
	}
}

// Keep synchronous exchanges separate from asynchronous acknowledgements.
func timings(s lbstats.Series) map[string]any {
	sync, async := s.Timings()
	out := map[string]any{}
	if sync.Cumulative.Response.Count > 0 {
		out["sync"] = timingStats(sync)
	}
	if async.Cumulative.Response.Count > 0 {
		out["async"] = timingStats(async)
	}
	return out
}

// Report shared wake operations separately from individual waiting requests.
func wakeStats(w *wake.RingStatus) map[string]any {
	if w == nil {
		return nil
	}
	s := w.Stats
	operation, hold := s.Durations()
	return map[string]any{
		"waking":               w.Waking,
		"hold_timeout_seconds": w.Timeout.Seconds(),
		"triggered_total":      s.Triggered,
		"succeeded_total":      s.Ready,
		"failed_total":         s.Failed,
		"waiting_requests":     s.Waiting,
		"released_total":       s.Released,
		"hold_timeouts_total":  s.Timeouts,
		"hold_cancelled_total": s.Cancelled,
		"wake_duration":        shared.Seconds(operation),
		"hold_duration":        shared.Seconds(hold),
	}
}

// Join routing membership with live counters and optional wake state.
func inventory(v routing.LiveView) ([]map[string]any, []map[string]any) {
	rings := make([]map[string]any, 0, len(v.Inventory))
	targets := make([]map[string]any, 0, v.Workers)
	var selections uint64
	for _, s := range v.Rings {
		selections += s.Selected
	}
	for _, info := range v.Inventory {
		s := v.Rings[info.ID]
		ring := outcomes(s.Outcomes)
		ring["ring_id"] = info.ID
		ring["architecture"] = info.Arch
		ring["state"] = info.State
		ring["workers"] = len(info.Targets)
		ring["selected_total"] = s.Selected
		ring["pending_selections"] = s.Pending
		ring["local_rejections_total"] = s.LocalRejected
		ring["fallback_in_total"] = s.FallbackIn
		ring["fallback_out_total"] = s.FallbackOut
		if selections > 0 {
			ring["selected_share"] = float64(s.Selected) / float64(selections)
		}
		if s.Selected > 0 {
			ring["fallback_rate"] = float64(s.FallbackOut) / float64(s.Selected)
		}
		if s.Forwarded > 0 {
			ring["fallback_in_rate"] = float64(s.FallbackIn) / float64(s.Forwarded)
		}
		ring["wake"] = wakeStats(info.Wake)
		ring["timing"] = timings(s.Series)
		ring["workers_with_feedback"] = info.Measured
		if info.Measured > 0 {
			ring["free_cpu"] = info.FreeCPU
			ring["free_memory_mb"] = info.FreeMemoryMB
		}
		rings = append(rings, ring)
		for _, node := range info.Targets {
			t := v.Targets[node.ID]
			item := outcomes(t.Outcomes)
			item["generation"] = t.Generation
			item["response_sum_seconds"] = t.ResponseSum.Seconds()
			item["node_id"] = node.ID
			item["ring_id"] = info.ID
			item["architecture"] = node.Arch
			item["machine_tag"] = node.Tag
			item["last_forwarded_at"] = shared.Timestamp(t.LastForwarded)
			m := node.Resources
			item["last_feedback_at"] = shared.Timestamp(m.LastFeedback)
			if !m.LastFeedback.IsZero() {
				item["free_cpu"] = m.FreeCPU
				item["free_memory_mb"] = m.FreeMemoryMB
				item["total_memory_mb"] = m.TotalMemoryMB
			}
			targets = append(targets, item)
		}
	}
	return rings, targets
}

// Describe recent proxy outcomes without retaining request bodies.
func history(items []lbstats.Invocation) []map[string]any {
	rows := make([]map[string]any, 0, len(items))
	for _, i := range items {
		row := map[string]any{
			"finished_at":     i.Finished.UTC(),
			"function":        i.Function,
			"selected_ring":   i.Selected,
			"forwarded_ring":  i.Forwarded,
			"node_id":         i.Target,
			"result":          i.Result,
			"http_status":     i.Status,
			"elapsed_seconds": i.Elapsed.Seconds(),
		}
		if i.SLOEvaluated {
			row["slo_met"] = i.SLOMet
		}
		if i.Forwarded != "" && i.Selected != i.Forwarded {
			row["fallback_reason"] = mab.FallbackReasonSelectedArmNoCandidate
		}
		rows = append(rows, row)
	}
	return rows
}

// Expose traffic and SLO observations for retained function generations.
func functions(items []lbstats.Function) []map[string]any {
	rows := make([]map[string]any, 0, len(items))
	for _, f := range items {
		row := outcomes(f.Outcomes)
		row["function"] = f.Name
		row["generation"] = f.Generation
		row["received_total"] = f.Received
		row["pending"] = f.Pending
		row["fallbacks_total"] = f.Fallbacks
		row["slo_evaluated_total"] = f.SLOEvaluated
		row["slo_violated_total"] = f.SLOViolated
		row["timing"] = timings(f.Series)
		row["recent"] = history(f.Recent)
		rows = append(rows, row)
	}
	return rows
}

type route struct {
	Selected  string `json:"selected_ring"`
	Forwarded string `json:"forwarded_ring"`
	Count     uint64 `json:"count"`
}

// List selected and actual destinations for routing analysis.
func routes(counts map[lbstats.Route]uint64) []route {
	rows := make([]route, 0, len(counts))
	for k, n := range counts {
		rows = append(rows, route{k.Selected, k.Forwarded, n})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Selected != rows[j].Selected {
			return rows[i].Selected < rows[j].Selected
		}
		return rows[i].Forwarded < rows[j].Forwarded
	})
	return rows
}

// Expose bandit feedback counters only when the policy uses them.
func decisions(enabled bool) map[string]any {
	if !enabled {
		return nil
	}
	stats := mab.GlobalDecisionStats.Snapshot()
	return map[string]any{
		"direct_total":           stats.DirectExecutions,
		"fallback_total":         stats.FallbackExecutions,
		"cancelled_total":        stats.CancelledDecisions,
		"pending":                mab.GlobalDecisionStorage.Pending(),
		"missing_feedback_total": stats.MissingFeedback,
		"invalid_feedback_total": stats.InvalidFeedback,
	}
}
