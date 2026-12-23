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
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/infracontroller"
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
		payload := contract.Snapshot{
			SchemaVersion: 1, InstanceID: instance, NodeID: id,
			RingID: s.RingID, Area: s.Area, Architecture: s.Arch,
			StartedAt:     started,
			SampledAt:     s.SampledAt.UTC(),
			UptimeSeconds: s.SampledAt.Sub(started).Seconds(),
			Stats:         snapshot(s),
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			logging.L().Warn("IC snapshot write failed", "err", err)
		}
	})
	return mux
}

// Report command and node-operation counts separately. A command can affect several nodes.
func snapshot(s ic.ControllerStats) contract.Stats {
	accepted := s.ScaleInAccepted + s.ScaleOutAccepted + s.HoldCount
	return contract.Stats{
		Pool: &contract.Pool{
			Nodes: counts(s.Pool.Counts), Capacity: counts(s.Pool.Capacity),
			MinCapacity:       s.MinNodes,
			MaxCapacity:       s.MaxNodes,
			RemainingCapacity: s.RemainingQuota,
			StateVersion:      s.StateVersion,
		},
		Resources: resources(s.Pool),
		Nodes:     nodes(s), Flavors: flavors(s),
		Scaling: map[string]any{
			"can_scale_in":               s.CanScaleIn,
			"can_scale_out":              s.CanScaleOut,
			"cooldown_remaining_seconds": s.CooldownRemaining.Seconds(),
			"last_action":                s.LastAction, "last_action_at": shared.Timestamp(s.LastActionAt),
		},
		Commands: map[string]any{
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
		RecentCommands: commands(s.Recent, s.SampledAt),
		Lifecycle: map[string]any{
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
		Failures: s.Failures,
		Wake: map[string]any{
			"received_total":    s.WakeRequests,
			"accepted_total":    s.WakeCount,
			"rejected_total":    s.WakeRejected,
			"noop_total":        s.WakeNoop,
			"resumed_total":     s.WakeResumed,
			"provisioned_total": s.WakeProvisioned,
			"failed_total":      s.WakeFailed,
		},
		Timing:      timings(s.Snapshot),
		Observation: observation(s),
	}
}

// Measure active commands up to the sample time and closed commands up to completion.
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
			"finished_at":      shared.Timestamp(e.Finished),
			"duration_seconds": end.Sub(e.Started).Seconds(),
			"requested":        e.Requested,
			"scheduled":        e.Scheduled,
			"succeeded":        e.Succeeded,
			"failed":           e.Failed,
		})
	}
	return rows
}

// Compute per-stage quantiles on the detached controller windows.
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
