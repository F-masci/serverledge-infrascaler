package infracontroller

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/ui"
)

// DashboardMeta holds static startup metadata shown in the Infra Controller's TUI header panel.
type DashboardMeta struct {
	ListenAddr     string
	ProviderKind   string
	PowerMeterKind string
}

// NewDashboard builds a live terminal dashboard tailored to this Infra Controller instance,
// combining static configuration, live pool/action metrics, and the shared bottom log panel.
func (c *Controller) NewDashboard(meta DashboardMeta, uiCfg ui.Config, logs *ui.LogBuffer, color bool) *ui.Dashboard {
	standbyText := "disabled"
	if c.cfg.StandbyEnabled && c.standbyProvider != nil {
		standbyText = fmt.Sprintf("enabled (max %d, timeout %s)", c.cfg.MaxStandbyNodes, c.cfg.StandbyTimeout)
	} else if c.cfg.StandbyEnabled {
		standbyText = "unsupported by provider"
	}

	flavorParts := make([]string, 0, len(c.cfg.Flavors))
	for _, f := range c.cfg.Flavors {
		flavorParts = append(flavorParts, fmt.Sprintf("%s (%.1fc/%dMB)", f.Name, f.CPUs, f.MemoryMB))
	}

	staticCfg := []ui.KV{
		{Key: "Area", Value: c.cfg.Area},
		{Key: "Provider", Value: meta.ProviderKind},
		{Key: "Ring", Value: c.cfg.RingID},
		{Key: "Listen", Value: meta.ListenAddr},
		{Key: "Pool bounds", Value: fmt.Sprintf("%d..%d units", c.cfg.MinNodes, c.cfg.MaxNodes)},
		{Key: "Standby", Value: standbyText},
		{Key: "Flavors", Value: strings.Join(flavorParts, ", ")},
		{Key: "etcd", Value: c.cfg.EtcdAddress},
		{Key: "LB URL", Value: c.cfg.LBBaseURL},
		{Key: "Power meter", Value: meta.PowerMeterKind},
	}

	return ui.NewDashboard(ui.DashboardOptions{
		Title:           fmt.Sprintf("ic · %s", c.cfg.RingID),
		StaticConfig:    staticCfg,
		Layout:          c.dashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func (c *Controller) dashboardSections(width, rows int) []ui.Section {
	s := c.Stats()

	lastAction := "—"
	if s.LastAction != "" {
		ago := time.Since(s.LastActionAt).Round(time.Second)
		lastAction = fmt.Sprintf("%s (%s ago)", s.LastAction, ago)
	}

	var sections []ui.Section
	add := func(title string, lines []string) {
		n := min(rows-2, len(lines))
		if n <= 0 {
			return
		}
		sections = append(sections, ui.Section{Title: title, Lines: lines[:n]})
		rows -= n + 2
	}
	p := s.Pool
	pool := []string{
		fmt.Sprintf("%d nodes · %d ready · %d boot · %d drain · %d standby", len(s.Nodes), p.Counts[NodeStateReady], p.Counts[NodeStateProvisioning], p.Counts[NodeStateDraining], p.Counts[NodeStateStandby]),
		fmt.Sprintf("Capacity %d ready · %d free / %d · v%d", s.ReadyNodes, s.RemainingQuota, s.MaxNodes, s.StateVersion),
		fmt.Sprintf("Scale in %t · out %t · cooldown %s", s.CanScaleIn, s.CanScaleOut, s.CooldownRemaining.Round(time.Millisecond)),
		fmt.Sprintf("Last %s · %d pending", lastAction, len(s.Active)),
	}
	if p.Measured > 0 && p.MeasuredCPU > 0 && p.MeasuredMemory > 0 {
		pool = append(pool, fmt.Sprintf("CPU %.1f%% · mem %.1f%% · %d in flight · %d sampled", 100*p.UsedCPU/p.MeasuredCPU, 100*float64(p.UsedMemory)/float64(p.MeasuredMemory), p.InFlight, p.Measured))
	}
	add("Pool & capacity", pool)
	add("Commands & lifecycle", []string{
		fmt.Sprintf("Out %d · in %d · hold %d · rejected %d", s.ScaleOutAccepted, s.ScaleInAccepted, s.HoldCount, s.RejectedCount),
		fmt.Sprintf("Completed %d · partial %d · failed %d", s.Completed, s.Partial, s.Failed),
		fmt.Sprintf("Ready %d (%d resumed) · suspended %d · terminated %d", s.ScaleOutCompleted, s.StandbyResumes, s.ScaleInSuspended, s.ScaleInTerminated),
		fmt.Sprintf("Wake %d · no-op %d · rejected %d · failed %d", s.WakeCount, s.WakeNoop, s.WakeRejected, s.WakeFailed),
	})
	o := s.Observation
	obs := []string{"No observations yet"}
	if !o.At.IsZero() {
		obs = []string{fmt.Sprintf("#%d · %s ago · sampled %d/%d · %s", s.ObserveCount, time.Since(o.At).Round(time.Second), o.Sampled, o.Expected, o.Duration.Round(time.Millisecond))}
		if o.LBAvailable {
			obs = append(obs, fmt.Sprintf("Arrivals %d · backlog %d · rejected %d", s.RecentArrivals, s.BacklogCount, s.IntervalRejections))
		} else if s.LBConfigured {
			obs = append(obs, "LB unavailable")
		}
		energy, cost := "—", "—"
		if o.EnergyOK {
			energy = fmt.Sprintf("%.5f kWh", o.EnergyKWh)
		}
		if o.CostOK {
			cost = fmt.Sprintf("%.4f", o.Cost)
		}
		obs = append(obs, "Energy "+energy+" · cost "+cost)
	}
	add("Last observation", obs)
	var recent, nodes []string
	for _, e := range s.Recent {
		line := fmt.Sprintf("%s %s · %s · %d/%d", e.Finished.Format("15:04:05"), e.Action, e.Result, e.Succeeded, e.Requested)
		if width > 60 {
			line += fmt.Sprintf(" · %s · %s", e.Finished.Sub(e.Started).Round(time.Millisecond), strconv.QuoteToGraphic(e.ID))
		}
		recent = append(recent, line)
	}
	add("Recent commands", recent)
	for _, n := range s.Nodes[:min(len(s.Nodes), 5)] {
		nodes = append(nodes, fmt.Sprintf("%s · %s · %s · weight %d", n.ID, n.State, n.Flavor, n.Weight))
	}
	add("Workers", nodes)
	return sections
}
