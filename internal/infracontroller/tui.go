package infracontroller

import (
	"fmt"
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
		{Key: "Pool bounds", Value: fmt.Sprintf("%d..%d nodes", c.cfg.MinNodes, c.cfg.MaxNodes)},
		{Key: "Standby", Value: standbyText},
		{Key: "Flavors", Value: strings.Join(flavorParts, ", ")},
		{Key: "etcd", Value: c.cfg.EtcdAddress},
		{Key: "LB URL", Value: c.cfg.LBBaseURL},
		{Key: "Power meter", Value: meta.PowerMeterKind},
	}

	return ui.NewDashboard(ui.DashboardOptions{
		Title:           fmt.Sprintf("ic · %s", c.cfg.RingID),
		StaticConfig:    staticCfg,
		MetricsProvider: c.dashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func (c *Controller) dashboardSections() []ui.Section {
	s := c.Stats()

	lastAction := "—"
	if s.LastAction != "" {
		ago := time.Since(s.LastActionAt).Round(time.Second)
		lastAction = fmt.Sprintf("%s (%s ago)", s.LastAction, ago)
	}

	return []ui.Section{
		{
			Title: "Pool & Activity",
			Items: []ui.KV{
				{
					Key:   "Nodes",
					Value: fmt.Sprintf("%d ready · %d prov · %d drain · %d standby", s.ReadyNodes, s.ProvisioningNodes, s.DrainingNodes, s.StandbyNodes),
				},
				{
					Key:   "Quota free",
					Value: fmt.Sprintf("%d / %d", s.RemainingQuota, s.MaxNodes),
				},
				{
					Key:   "Utilization",
					Value: fmt.Sprintf("CPU %.1f%% · Mem %.1f%%", s.AvgCPUUtil*100, s.AvgMemUtil*100),
				},
				{
					Key:   "Traffic",
					Value: fmt.Sprintf("arrivals %d · backlog %d · rej %d", s.RecentArrivals, s.BacklogCount, s.IntervalRejections),
				},
				{
					Key:   "Scale-Out",
					Value: fmt.Sprintf("%d req · %d ok · %d fail (%d resume)", s.ScaleOutAccepted, s.ScaleOutCompleted, s.ScaleOutFailed, s.StandbyResumes),
				},
				{
					Key:   "Scale-In",
					Value: fmt.Sprintf("%d req · %d standby · %d term · %d fail", s.ScaleInAccepted, s.ScaleInSuspended, s.ScaleInTerminated, s.ScaleInFailed),
				},
				{
					Key:   "Wake / Hold",
					Value: fmt.Sprintf("%d wake · %d hold · %d rejected", s.WakeCount, s.HoldCount, s.RejectedCount),
				},
				{
					Key:   "Observations",
					Value: fmt.Sprintf("%d (v%d)", s.ObserveCount, s.StateVersion),
				},
				{
					Key:   "Last action",
					Value: lastAction,
				},
				{
					Key:   "Energy / Cost",
					Value: fmt.Sprintf("%.5f kWh · %.4f", s.LastEnergyKWh, s.LastAllocCost),
				},
			},
		},
	}
}
