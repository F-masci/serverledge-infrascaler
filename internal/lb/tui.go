package lb

import (
	"fmt"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/lb/routing/policy"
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

	holdText := "disabled"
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
		{Key: "Hold timeout", Value: holdText},
		{Key: "etcd", Value: etcdAddr},
		{Key: "Config", Value: confDisplay},
	}

	return ui.NewDashboard(ui.DashboardOptions{
		Title:           fmt.Sprintf("lb · %s", meta.Area),
		StaticConfig:    staticCfg,
		MetricsProvider: lbDashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func lbDashboardSections() []ui.Section {
	s := Stats()

	coldPct := 0.0
	if feedback := s.WarmStarts + s.ColdStarts; feedback > 0 {
		coldPct = (float64(s.ColdStarts) / float64(feedback)) * 100.0
	}

	ringLines := make([]string, 0, len(s.Rings))
	for _, r := range s.Rings {
		wakeTag := ""
		if r.WakeEnabled {
			wakeTag = " · wake"
		}
		archPart := ""
		if r.Arch != "" {
			archPart = fmt.Sprintf(" (%s)", r.Arch)
		}
		ringLines = append(ringLines, fmt.Sprintf(
			"• %s%s: %d nodes · in-flight %d · arrivals %d · rej %d%s",
			r.RingID, archPart, r.Nodes, r.InFlight, r.Arrivals, r.Rejections, wakeTag,
		))
	}

	ringsSummary := fmt.Sprintf("%d rings · %d nodes", len(s.Rings), s.TotalNodes)
	if len(s.Rings) == 0 {
		ringsSummary = "0 rings · 0 nodes"
	}

	sec := ui.Section{
		Title: "Routing & Traffic",
		Items: []ui.KV{
			{Key: "Topology", Value: ringsSummary},
			{Key: "In-flight", Value: fmt.Sprintf("%d", s.InFlight)},
			{Key: "Requests", Value: fmt.Sprintf("%d invoke · %d other", s.InvokeRequests, s.NonInvokeRequests)},
			{Key: "Completed", Value: fmt.Sprintf("%d · cold %.1f%% of feedback", s.CompletedRequests, coldPct)},
			{Key: "Rejections", Value: fmt.Sprintf("%d · fallbacks %d", s.LocalRejections()+s.WorkerRejections, s.Fallbacks)},
			{Key: "Wake-on-demand", Value: fmt.Sprintf("%d triggered · %d timeouts", s.WakeTriggered, s.WakeTimeouts)},
			{Key: "Membership", Value: fmt.Sprintf("+%d added · -%d removed", s.TargetsAdded, s.TargetsRemoved)},
		},
	}
	if len(ringLines) > 0 {
		sec.Lines = append([]string{""}, ringLines...)
	}
	_ = strings.TrimSpace // keep imports clean if adjusted later
	return []ui.Section{sec}
}
