// Package monitoring exposes read-only local controller snapshots.
package monitoring

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/lithammer/shortuuid"
	ic "github.com/serverledge-faas/serverledge/internal/infracontroller"
	"github.com/serverledge-faas/serverledge/internal/logging"
	stats "github.com/serverledge-faas/serverledge/internal/stats/infracontroller"
	"github.com/serverledge-faas/serverledge/internal/stats/window"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

const Path = "/monitoring"

// Reading this endpoint never invokes ObserveRing or advances interval meters.
func Handler(c *ic.Controller, id string) http.Handler {
	started, instance := time.Now().UTC(), shortuuid.New()
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+Path, func(w http.ResponseWriter, r *http.Request) {
		s := c.Stats()
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		payload := map[string]any{
			"schema_version": 1, "instance_id": instance, "node_id": id,
			"ring_id": s.RingID, "area": s.Area, "architecture": s.Arch,
			"started_at":     started,
			"sampled_at":     s.SampledAt.UTC(),
			"uptime_seconds": s.SampledAt.Sub(started).Seconds(),
			"stats":          snapshot(s),
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			logging.L().Warn("IC snapshot write failed", "err", err)
		}
	})
	return mux
}

func timestamp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func snapshot(s ic.ControllerStats) map[string]any {
	accepted := s.ScaleInAccepted + s.ScaleOutAccepted + s.HoldCount
	return map[string]any{
		"pool": map[string]any{
			"nodes": counts(s.Pool.Counts), "capacity": counts(s.Pool.Capacity),
			"min_capacity":       s.MinNodes,
			"max_capacity":       s.MaxNodes,
			"remaining_capacity": s.RemainingQuota,
			"state_version":      s.StateVersion,
		},
		"resources": resources(s.Pool),
		"nodes":     nodes(s), "flavors": flavors(s),
		"scaling": map[string]any{
			"can_scale_in":               s.CanScaleIn,
			"can_scale_out":              s.CanScaleOut,
			"cooldown_remaining_seconds": s.CooldownRemaining.Seconds(),
			"last_action":                s.LastAction, "last_action_at": timestamp(s.LastActionAt),
		},
		"commands": map[string]any{
			"received_total":   accepted + s.RejectedCount + s.Duplicates,
			"duplicates_total": s.Duplicates,
			"accepted_total":   accepted,
			"hold_total":       s.HoldCount,
			"scale_out_total":  s.ScaleOutAccepted,
			"scale_in_total":   s.ScaleInAccepted,
			"rejected_total":   s.RejectedCount,
			"completed_total":  s.Completed,
			"partial_total":    s.Partial,
			"failed_total":     s.Failed,
			"receipt_limit":    s.ReceiptLimit, "retained": s.Receipts, "evicted_total": s.Evicted,
			"active": commands(s.Active, s.SampledAt),
		},
		"recent_commands": commands(s.Recent, s.SampledAt),
		"lifecycle": map[string]any{
			"requested_total":           s.Requested,
			"scheduled_total":           s.Scheduled,
			"pending":                   s.Scheduled - s.ScaleOutCompleted - s.ScaleOutFailed - s.ScaleInSuspended - s.ScaleInTerminated - s.ScaleInFailed,
			"scale_out_completed_total": s.ScaleOutCompleted,
			"scale_out_failed_total":    s.ScaleOutFailed,
			"resumed_total":             s.StandbyResumes,
			"suspended_total":           s.ScaleInSuspended,
			"terminated_total":          s.ScaleInTerminated,
			"scale_in_failed_total":     s.ScaleInFailed,
			"standby_expired_total":     s.StandbyExpired,
		},
		"failures": s.Failures,
		"wake": map[string]any{
			"received_total":    s.WakeRequests,
			"accepted_total":    s.WakeCount,
			"rejected_total":    s.WakeRejected,
			"noop_total":        s.WakeNoop,
			"resumed_total":     s.WakeResumed,
			"provisioned_total": s.WakeProvisioned,
			"failed_total":      s.WakeFailed,
		},
		"timing":      timings(s.Snapshot),
		"observation": observation(s),
	}
}

func commands(items []stats.Command, now time.Time) []map[string]any {
	rows := make([]map[string]any, 0, len(items))
	for _, e := range items {
		end := e.Finished
		if end.IsZero() {
			end = now
			e.Result = "pending"
		}
		rows = append(rows, map[string]any{
			"command_id":       e.ID,
			"action":           e.Action,
			"origin":           e.Origin,
			"result":           e.Result,
			"reason":           e.Reason,
			"started_at":       e.Started.UTC(),
			"finished_at":      timestamp(e.Finished),
			"duration_seconds": end.Sub(e.Started).Seconds(),
			"requested":        e.Requested,
			"scheduled":        e.Scheduled,
			"succeeded":        e.Succeeded,
			"failed":           e.Failed,
		})
	}
	return rows
}

func timings(s stats.Snapshot) map[string]any {
	out := map[string]any{"window_size": window.DefaultSize}
	for stage, w := range s.Timings {
		var summary window.DurationStats
		for _, d := range w.Values() {
			summary.Observe(d)
		}
		row := map[string]any{"duration": shared.Seconds(summary)}
		switch stage {
		case "observe", "scale_in", "scale_out", "resume", "wake":
			row["quantiles_seconds"] = shared.Quantiles(window.ResponseQuantiles(w.Values()))
		}
		out[stage] = row
	}
	return out
}
