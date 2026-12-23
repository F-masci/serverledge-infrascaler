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
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/lb"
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
		return c.JSON(http.StatusOK, contract.Snapshot{
			SchemaVersion:     1,
			InstanceID:        instanceID,
			NodeID:            node.LocalNode.Key,
			Area:              region,
			StartedAt:         startedAt,
			SampledAt:         now,
			UptimeSeconds:     now.Sub(startedAt).Seconds(),
			RoutingPolicy:     mode,
			ArchitectureAware: aware,
			MABEnabled:        aware && mode == policy.MAB,
			WakeEnabled:       wake,
			Stats: contract.Stats{
				Rings:                          rings,
				Targets:                        targets,
				Functions:                      functions(view.Functions),
				FunctionLimit:                  lbstats.MaxFunctions,
				UntrackedFunctionRequestsTotal: view.Skipped,
				Recent:                         history(view.Recent),
				MAB:                            decisions(aware && mode == policy.MAB),
				Timing: map[string]any{
					"window_size": window.DefaultSize,
					"sync":        timingStats(lbstats.SyncTimings.Snapshot()),
					"async":       timingStats(lbstats.AsyncTimings.Snapshot()),
				},
				Topology: map[string]any{
					"rings":                 len(rings),
					"workers":               view.Workers,
					"targets_added_total":   t.TargetsAdded,
					"targets_removed_total": t.TargetsRemoved,
				},
				Traffic: &contract.Traffic{
					ReceivedTotal:            t.InvokeRequests,
					NonInvokeTotal:           t.NonInvokeRequests,
					ForwardedTotal:           t.Forwarded,
					CompletedTotal:           t.CompletedRequests,
					Pending:                  t.Pending,
					InFlight:                 t.InFlight,
					WaitingWake:              t.WaitingWake,
					SyncSuccessTotal:         t.ColdStarts + t.WarmStarts,
					AsyncAcceptedTotal:       t.AsyncAccepted,
					UnclassifiedSuccessTotal: t.UnknownSuccess,
					WarmStartsTotal:          t.WarmStarts,
					ColdStartsTotal:          t.ColdStarts,
					CancelledTotal:           t.Cancelled,
					ResponsesTotal: map[string]int64{
						"1xx": t.HTTP[1],
						"2xx": t.HTTP[2],
						"3xx": t.HTTP[3],
						"4xx": t.HTTP[4],
						"5xx": t.HTTP[5],
					},
				},
				Rejections: map[string]any{
					"local_total":              t.LocalRejections(),
					"worker_total":             t.WorkerRejections,
					"unknown_function_total":   t.UnknownFunction,
					"no_compatible_ring_total": t.NoCompatibleRing,
					"selection_failure_total":  t.SelectionFailure,
					"no_candidate_total":       t.NoCandidate,
					"wake_timeout_total":       t.WakeTimeouts,
				},
				Errors: map[string]any{
					"worker_total":              t.WorkerErrors,
					"proxy_total":               t.ProxyErrors,
					"connection_failures_total": t.ConnectionFailures,
					"upstream_timeouts_total":   t.Timeouts,
				},
				Routing: map[string]any{
					"matrix":                routes(view.Routes),
					"matrix_overflow_total": view.Overflow,
					"fallbacks_total":       t.Fallbacks,
					"wake_triggered_total":  t.WakeTriggered,
				},
			},
		})
	}
}
