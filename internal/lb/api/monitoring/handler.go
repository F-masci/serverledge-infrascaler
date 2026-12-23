package monitoring

import (
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/lithammer/shortuuid"

	"github.com/serverledge-faas/serverledge/internal/lb/routing"
	"github.com/serverledge-faas/serverledge/internal/lb/routing/policy"
	"github.com/serverledge-faas/serverledge/internal/node"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	"github.com/serverledge-faas/serverledge/internal/stats/window"
)

const Path = "/monitoring"

var (
	startedAt  = time.Now().UTC()
	instanceID = shortuuid.New()
)

// The live view never reads or resets the IC's per-ring control windows.
func Handler(b routing.Balancer, region string, aware bool) echo.HandlerFunc {
	return func(c echo.Context) error {
		view := b.Live()
		rings, targets := inventory(view)
		mode, wake := b.Mode()
		t := lbstats.Counters.Snapshot()
		now := time.Now().UTC()
		c.Response().Header().Set("Cache-Control", "no-store")
		return c.JSON(http.StatusOK, echo.Map{
			"schema_version":     1,
			"instance_id":        instanceID,
			"node_id":            node.LocalNode.Key,
			"area":               region,
			"started_at":         startedAt,
			"sampled_at":         now,
			"uptime_seconds":     now.Sub(startedAt).Seconds(),
			"routing_policy":     mode,
			"architecture_aware": aware,
			"mab_enabled":        aware && mode == policy.MAB,
			"wake_enabled":       wake,
			"stats": echo.Map{
				"rings":                             rings,
				"targets":                           targets,
				"functions":                         functions(view.Functions),
				"function_limit":                    lbstats.MaxFunctions,
				"untracked_function_requests_total": view.Skipped,
				"recent":                            history(view.Recent),
				"mab":                               decisions(aware && mode == policy.MAB),
				"timing": echo.Map{
					"window_size": window.DefaultSize,
					"sync":        timingStats(lbstats.SyncTimings.Snapshot()),
					"async":       timingStats(lbstats.AsyncTimings.Snapshot()),
				},
				"topology": echo.Map{
					"rings":                 len(rings),
					"workers":               view.Workers,
					"targets_added_total":   t.TargetsAdded,
					"targets_removed_total": t.TargetsRemoved,
				},
				"traffic": echo.Map{
					"received_total":             t.InvokeRequests,
					"non_invoke_total":           t.NonInvokeRequests,
					"forwarded_total":            t.Forwarded,
					"completed_total":            t.CompletedRequests,
					"pending":                    t.Pending,
					"in_flight":                  t.InFlight,
					"waiting_wake":               t.WaitingWake,
					"sync_success_total":         t.ColdStarts + t.WarmStarts,
					"async_accepted_total":       t.AsyncAccepted,
					"unclassified_success_total": t.UnknownSuccess,
					"warm_starts_total":          t.WarmStarts,
					"cold_starts_total":          t.ColdStarts,
					"cancelled_total":            t.Cancelled,
					"responses_total": echo.Map{
						"1xx": t.HTTP[1],
						"2xx": t.HTTP[2],
						"3xx": t.HTTP[3],
						"4xx": t.HTTP[4],
						"5xx": t.HTTP[5],
					},
				},
				"rejections": echo.Map{
					"local_total":              t.LocalRejections(),
					"worker_total":             t.WorkerRejections,
					"unknown_function_total":   t.UnknownFunction,
					"no_compatible_ring_total": t.NoCompatibleRing,
					"selection_failure_total":  t.SelectionFailure,
					"no_candidate_total":       t.NoCandidate,
					"wake_timeout_total":       t.WakeTimeouts,
				},
				"errors": echo.Map{
					"worker_total":              t.WorkerErrors,
					"proxy_total":               t.ProxyErrors,
					"connection_failures_total": t.ConnectionFailures,
					"upstream_timeouts_total":   t.Timeouts,
				},
				"routing": echo.Map{
					"matrix":                routes(view.Routes),
					"matrix_overflow_total": view.Overflow,
					"fallbacks_total":       t.Fallbacks,
					"wake_triggered_total":  t.WakeTriggered,
				},
			},
		})
	}
}
