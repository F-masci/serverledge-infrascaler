package lb

import (
	"fmt"
	"strconv"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/routing/policy"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	"github.com/serverledge-faas/serverledge/internal/ui"
)

// DashboardMeta holds static startup metadata shown in the Load Balancer's TUI header panel.
type DashboardMeta struct {
	Area       string
	ConfigFile string
}

// NewDashboard builds a live terminal dashboard tailored to the Load Balancer,
// combining static configuration, live routing/traffic counters, active rings, and the bottom Logs panel.
func NewDashboard(meta DashboardMeta, uiCfg ui.Config, logs *ui.LogBuffer, color bool) *ui.Dashboard {
	port := config.GetInt(config.API_PORT, 1323)
	archAware := config.GetBool(config.Arch_AWARENESS, false)
	mode := config.GetString(config.LB_MODE, policy.RR)
	replicas := config.GetInt(config.REPLICAS, 128)
	refreshS := config.GetInt(config.LB_REFRESH_INTERVAL, 30)
	holdS := config.GetFloat(config.LB_HOLD_TIMEOUT_S, 0.0)
	etcdAddr := config.GetString(config.ETCD_ADDRESS, "localhost:2379")

	holdText := "unset"
	if holdS > 0 {
		holdText = fmt.Sprintf("%.1fs", holdS)
	}
	confDisplay := meta.ConfigFile
	if confDisplay == "" {
		confDisplay = "(defaults)"
	}

	staticCfg := []ui.KV{
		{Key: "Area", Value: meta.Area},
		{Key: "Listen", Value: fmt.Sprintf(":%d", port)},
		{Key: "Mode", Value: fmt.Sprintf("%s (arch-aware=%t)", mode, archAware)},
		{Key: "Hash ring", Value: fmt.Sprintf("%d replicas · refresh %ds", replicas, refreshS)},
		{Key: "Default hold", Value: holdText},
		{Key: "etcd", Value: etcdAddr},
		{Key: "Config", Value: confDisplay},
	}

	return ui.NewDashboard(ui.DashboardOptions{
		Title:           fmt.Sprintf("lb · %s", meta.Area),
		StaticConfig:    staticCfg,
		Layout:          lbDashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func lbDashboardSections(width, rows int) []ui.Section {
	s := Stats()
	var sections []ui.Section
	add := func(title string, lines []string, limit int) {
		n := min(len(lines), limit, rows-2)
		if n <= 0 {
			return
		}
		sections = append(sections, ui.Section{Title: title, Lines: lines[:n]})
		rows -= n + 2
	}
	compact := width < 68
	traffic := []string{
		fmt.Sprintf("%d workers · %d rings · %d pending", s.Workers, len(s.Inventory), s.Pending),
		fmt.Sprintf("In flight %d · waiting for wake %d", s.InFlight, s.WaitingWake),
		fmt.Sprintf("Received %d · completed %d · other %d", s.InvokeRequests, s.CompletedRequests, s.NonInvokeRequests),
		fmt.Sprintf("Rejected %d · errors %d · cancelled %d", s.LocalRejections()+s.WorkerRejections, s.WorkerErrors+s.ProxyErrors, s.Cancelled),
	}
	if !compact {
		traffic = append(traffic, fmt.Sprintf("Warm %d · cold %d · async %d · fallback %d · targets +%d/-%d", s.WarmStarts, s.ColdStarts, s.AsyncAccepted, s.Fallbacks, s.TargetsAdded, s.TargetsRemoved))
		if t := lbstats.SyncTimings.Snapshot(); t.Window.Response.Count > 0 {
			traffic = append(traffic, fmt.Sprintf("Sync · mean %.2f ms · p95 %.2f ms · p99 %.2f ms", t.Window.Response.Mean().Seconds()*1000, t.Window.ResponseQuantiles.P95.Seconds()*1000, t.Window.ResponseQuantiles.P99.Seconds()*1000))
		}
		if s.Mode == policy.MAB {
			m := mab.GlobalDecisionStats.Snapshot()
			traffic = append(traffic, fmt.Sprintf("MAB · direct %d · fallback %d · cancelled %d", m.DirectExecutions, m.FallbackExecutions, m.CancelledDecisions))
		}
	}
	add("Routing & traffic", traffic, len(traffic))
	var rings, targets, functions, recent []string
	for _, r := range s.Inventory {
		v := s.Rings[r.ID]
		line := fmt.Sprintf("%s · %s · %d nodes · %d sent", r.ID, r.State, len(r.Targets), v.Forwarded)
		if !compact {
			line += fmt.Sprintf(" · %d active · %d rejected · %d fallback in", v.InFlight, v.Rejected, v.FallbackIn)
		}
		if w := r.Wake; w != nil {
			line += fmt.Sprintf(" · %d waiting", w.Stats.Waiting)
			if !compact {
				line += fmt.Sprintf(" · wake %d/%d ready · %d timeouts", w.Stats.Ready, w.Stats.Triggered, w.Stats.Timeouts)
			}
		}
		rings = append(rings, line)
		for _, t := range r.Targets {
			if len(targets) >= 5 {
				break
			}
			a := s.Targets[t.ID]
			targets = append(targets, fmt.Sprintf("%s · %d sent · %d active · %d rejected · %d errors", t.ID, a.Forwarded, a.InFlight, a.Rejected, a.Errors))
		}
	}
	add("Rings", rings, max(1, rows/3))
	for _, i := range s.Recent {
		line := fmt.Sprintf("%s · %.2f ms · %s", i.Result, i.Elapsed.Seconds()*1000, strconv.QuoteToGraphic(i.Function))
		if !compact {
			line += fmt.Sprintf(" · %s → %s · %s", i.Selected, i.Forwarded, i.Target)
		}
		recent = append(recent, line)
	}
	add("Latest invocations", recent, 5)
	for _, f := range s.Functions[:min(5, len(s.Functions))] {
		functions = append(functions, fmt.Sprintf("%s · %d received · %d pending · %d SLO misses / %d", strconv.QuoteToGraphic(f.Name), f.Received, f.Pending, f.SLOViolated, f.SLOEvaluated))
	}
	add("Recent functions", functions, 5)
	add("Workers", targets, 5)
	return sections
}
