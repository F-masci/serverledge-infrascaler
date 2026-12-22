package node

import (
	"fmt"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/ui"
)

// DashboardMeta holds static startup metadata shown in the worker node's TUI header panel.
type DashboardMeta struct {
	ConfigFile       string
	SchedulingPolicy string
	TracingEnabled   bool
}

// NewDashboard builds a live terminal dashboard tailored to a ServerlEdge worker node.
func NewDashboard(meta DashboardMeta, uiCfg ui.Config, logs *ui.LogBuffer, color bool) *ui.Dashboard {
	port := config.GetInt(config.API_PORT, 1323)
	etcdAddr := config.GetString(config.ETCD_ADDRESS, "localhost:2379")
	metricsEnabled := config.GetBool(config.METRICS_ENABLED, false)
	confDisplay := meta.ConfigFile
	if confDisplay == "" {
		confDisplay = "(defaults)"
	}

	staticCfg := []ui.KV{
		{Key: "Node ID", Value: LocalNode.Key},
		{Key: "Area / Tag", Value: fmt.Sprintf("%s · %s (%s)", LocalNode.Area, LocalNode.MachineTag, LocalNode.Arch)},
		{Key: "Listen", Value: fmt.Sprintf(":%d", port)},
		{Key: "Policy", Value: meta.SchedulingPolicy},
		{Key: "etcd", Value: etcdAddr},
		{Key: "Telemetry", Value: fmt.Sprintf("metrics=%t · tracing=%t", metricsEnabled, meta.TracingEnabled)},
		{Key: "Config", Value: confDisplay},
	}

	return ui.NewDashboard(ui.DashboardOptions{
		Title:           fmt.Sprintf("node · %s", LocalNode.Key),
		StaticConfig:    staticCfg,
		MetricsProvider: nodeDashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func nodeDashboardSections() []ui.Section {
	s := Stats()

	stateText := "active"
	if s.Admission.Draining {
		stateText = "DRAINING"
	}

	cpuPct := 0.0
	if s.Resources.TotalCPUs > 0 {
		cpuPct = (s.Resources.UsedCPUs / s.Resources.TotalCPUs) * 100.0
	}
	memPct := 0.0
	if s.Resources.TotalMemMB > 0 {
		memPct = (float64(s.Resources.BusyMemMB) / float64(s.Resources.TotalMemMB)) * 100.0
	}

	totalInv := s.Executions.InvocationsOK + s.Executions.InvocationsFail
	coldPct := 0.0
	if totalInv > 0 {
		coldPct = (float64(s.Executions.ColdStarts) / float64(totalInv)) * 100.0
	}

	sec := ui.Section{
		Title: "Node & Pool",
		Items: []ui.KV{
			{Key: "State", Value: fmt.Sprintf("%s · in-flight %d", stateText, s.Admission.InFlight)},
			{Key: "Containers", Value: fmt.Sprintf("%d busy · %d warm", s.Containers.BusyContainers, s.Containers.WarmContainers)},
			{Key: "CPU", Value: fmt.Sprintf("%.2f / %.2f (%.1f%%)", s.Resources.UsedCPUs, s.Resources.TotalCPUs, cpuPct)},
			{Key: "Memory", Value: fmt.Sprintf("%d (+%d warm) / %d MB (%.1f%%)", s.Resources.BusyMemMB, s.Resources.WarmMemMB, s.Resources.TotalMemMB, memPct)},
			{Key: "Invocations", Value: fmt.Sprintf("%d ok · %d fail · %d drop · %d offload", s.Executions.InvocationsOK, s.Executions.InvocationsFail, s.Scheduling.Drops, s.Scheduling.Offloads)},
			{Key: "Starts", Value: fmt.Sprintf("%d warm · %d cold (%.1f%%)", s.Executions.WarmStarts, s.Executions.ColdStarts, coldPct)},
		},
	}

	if len(s.Containers.Pools) > 0 {
		lines := make([]string, 0, len(s.Containers.Pools)+1)
		lines = append(lines, "")
		for _, p := range s.Containers.Pools {
			lines = append(lines, fmt.Sprintf("• %s: %d busy · %d warm", p.Function, p.Busy, p.Warm))
		}
		sec.Lines = lines
	}

	return []ui.Section{sec}
}
