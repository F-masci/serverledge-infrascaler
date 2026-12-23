package node

import (
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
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
		Layout:          nodeDashboardSections,
		Logs:            logs,
		RefreshInterval: uiCfg.RefreshInterval,
		Color:           color,
	})
}

func nodeDashboardSections(width, rows int) []ui.Section {
	s := Stats()
	a, q, e, r, c := s.Admission, s.Scheduling, s.Executions, s.Resources, s.Containers
	state := "active"
	if a.Draining {
		state = "DRAINING"
	}
	fifo := "disabled"
	if q.QueueCapacity > 0 {
		fifo = fmt.Sprintf("%d / %d waiting", q.QueueLength, q.QueueCapacity)
	}
	ratio := func(n, total int64) string {
		if total == 0 {
			return "—"
		}
		return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(total))
	}
	var sections []ui.Section
	if width >= 68 && rows >= 20 {
		sections = []ui.Section{
			{Title: "Worker · current allocation", Items: []ui.KV{
				{Key: "State", Value: fmt.Sprintf("%s · %d in flight", state, a.InFlight)},
				{Key: "CPU", Value: fmt.Sprintf("%.2f / %.2f cores", r.UsedCPUs, r.TotalCPUs)},
				{Key: "Containers", Value: fmt.Sprintf("%d busy · %d warm", c.BusyContainers, c.WarmContainers)},
				{Key: "RAM (MB)", Value: fmt.Sprintf("%d busy + %d warm / %d", r.BusyMemMB, r.WarmMemMB, r.TotalMemMB)},
			}},
			{Title: "Admission & scheduling", Items: []ui.KV{
				{Key: "HTTP", Value: fmt.Sprintf("%d / %d admitted", a.HTTPAdmitted, a.HTTPReceived)},
				{Key: "FIFO", Value: fifo},
				{Key: "Submitted", Value: fmt.Sprintf("%d sync · %d async", q.SyncSubmissions, q.AsyncSubmissions)},
				{Key: "Rejected", Value: fmt.Sprintf("%d drain · %d drop", a.DrainRejections, q.Drops)},
			}},
			{Title: "Outcomes · since start", Items: []ui.KV{
				{Key: "Local", Value: fmt.Sprintf("%d OK · %d failed", e.InvocationsOK, e.InvocationsFail)},
				{Key: "Offloads", Value: fmt.Sprintf("%d total · %d failed", q.Offloads, q.OffloadFailures)},
				{Key: "Starts", Value: fmt.Sprintf("%d warm · %d cold (%s)", e.WarmStarts, e.ColdStarts, ratio(e.ColdStarts, e.ColdStarts+e.WarmStarts))},
				{Key: "Local SLO", Value: fmt.Sprintf("%d met · %d miss · %s", e.SLOMet, e.SLOViolated, ratio(e.SLOMet, e.SLOMet+e.SLOViolated))},
			}},
		}
		rows -= 12
	} else if width >= 68 && rows >= 18 {
		sections = []ui.Section{
			{Title: "Worker · current allocation", Lines: []string{
				fmt.Sprintf("%s · %d in flight · %d drain rejections", state, a.InFlight, a.DrainRejections),
				fmt.Sprintf("CPU %.2f / %.2f cores · RAM %d busy + %d warm / %d MB", r.UsedCPUs, r.TotalCPUs, r.BusyMemMB, r.WarmMemMB, r.TotalMemMB),
				fmt.Sprintf("Containers %d busy / %d warm · FIFO %s", c.BusyContainers, c.WarmContainers, fifo),
			}},
			{Title: "Scheduling & outcomes · since start", Lines: []string{
				fmt.Sprintf("Local %d OK / %d failed · %d warm / %d cold starts", e.InvocationsOK, e.InvocationsFail, e.WarmStarts, e.ColdStarts),
				fmt.Sprintf("Offloads %d attempted / %d failed · %d dropped", q.Offloads, q.OffloadFailures, q.Drops),
				fmt.Sprintf("Local SLO %d met / %d missed · %s met", e.SLOMet, e.SLOViolated, ratio(e.SLOMet, e.SLOMet+e.SLOViolated)),
			}},
		}
		rows -= 10
	} else if rows >= 11 {
		lines := []string{
			fmt.Sprintf("%s · %d in flight · %d dropped", state, a.InFlight, q.Drops),
			fmt.Sprintf("CPU %.1f/%.1f · RAM %d/%d MB", r.UsedCPUs, r.TotalCPUs, r.BusyMemMB+r.WarmMemMB, r.TotalMemMB),
			fmt.Sprintf("Local %d OK · %d failed", e.InvocationsOK, e.InvocationsFail),
			fmt.Sprintf("Offloads %d · %d failed", q.Offloads, q.OffloadFailures),
			fmt.Sprintf("SLO %d met · %d missed", e.SLOMet, e.SLOViolated),
			"FIFO " + fifo,
		}
		if width >= 68 {
			lines[0] += fmt.Sprintf(" · %d drain rejections", a.DrainRejections)
			lines[1] += fmt.Sprintf(" · containers %d busy / %d warm", c.BusyContainers, c.WarmContainers)
			lines[2] += fmt.Sprintf(" · %d warm / %d cold starts", e.WarmStarts, e.ColdStarts)
			lines[3] += fmt.Sprintf(" · %d local decisions", q.LocalDecisions)
			lines[5] += fmt.Sprintf(" · submissions %d sync / %d async", q.SyncSubmissions, q.AsyncSubmissions)
		}
		lines = lines[:min(len(lines), rows-10)]
		sections = append(sections, ui.Section{Title: "Worker · resources & activity", Lines: lines})
		rows -= len(lines) + 2
	}
	sections = append(sections, recentSection(width, min(5, rows-3)))
	rows -= 8
	if u := worker.Default.Usage(); u != nil && width >= 68 && len(sections) > 1 {
		lines := usageLines(u)
		if rows >= 6 {
			sections = append(sections, ui.Section{Title: "Measured usage · host / VM", Lines: lines})
			rows -= 2 + len(lines)
		} else if rows > 0 {
			n := min(rows, len(lines))
			sections[0].Lines = append(sections[0].Lines, lines[:n]...)
			rows -= n
		} else if rows == 0 && len(sections[0].Lines) >= 3 {
			sections[0].Lines[1] = lines[0]
		}
	}
	if rows > 0 && rows < 4 && width >= 68 {
		life, _ := worker.Default.RecentWorkloads(0)
		sections[0].Lines = append(sections[0].Lines, fmt.Sprintf("Created %d cold / %d prewarm · %d expired / %d evicted", life.ColdCreated, life.PrewarmCreated, life.Expired, life.Evicted))
		rows--
	}
	if rows >= 4 && width >= 68 {
		life, functions := worker.Default.RecentWorkloads(5)
		lines := []string{
			fmt.Sprintf("Created %d cold / %d prewarm · %d failed · %d evicted (%d MB)", life.ColdCreated, life.PrewarmCreated, life.CreationFailures, life.Evicted, life.EvictedMB),
			fmt.Sprintf("Expired %d · prewarm %d used / %d discarded unused", life.Expired, life.PrewarmUsed, life.PrewarmUnused),
		}
		if rows >= 5 && life.Lifetime.Count > 0 {
			lines = append(lines, fmt.Sprintf("Mean life %s · idle %s · %.1f uses · %.1f%% busy", life.Lifetime.Mean().Round(time.Millisecond), life.Idle.Mean().Round(time.Millisecond), life.Invocations.Mean(), life.Utilization()*100))
		}
		sections = append(sections, ui.Section{Title: "Container lifecycle", Lines: lines})
		rows -= len(lines) + 2
		if rows >= 4 && len(functions) > 0 {
			lines = []string{"Function                 OK   Fail   Drop  Remote   Cold   Warm"}
			for _, f := range functions[:min(rows-3, len(functions))] {
				w := f.Workload
				lines = append(lines, fmt.Sprintf("%-20.20s %6d %6d %6d %7d %6d %6d", cleanName(f.Name), w.Successes, w.Failures, w.Drops, w.Offloads, w.ColdStarts, w.WarmStarts))
			}
			sections = append(sections, ui.Section{Title: "Recent functions · current generation", Lines: lines})
			rows -= len(lines) + 2
			if rows >= 3 {
				var profiles []string
				for _, f := range functions {
					p := f.Profile
					if p.User.Count == 0 {
						continue
					}
					profiles = append(profiles, fmt.Sprintf("%-18.18s %.2f cores · %.1f%% of quota · %d samples", cleanName(f.Name), p.MeanCores, 100*p.MeanEfficiency, p.User.Count))
					if len(profiles) == rows-2 {
						break
					}
				}
				if len(profiles) > 0 {
					sections = append(sections, ui.Section{Title: "Warm invocation profiles", Lines: profiles})
					rows -= len(profiles) + 2
				}
			}
		}
	}
	if rows >= 4 && q.Drops > 0 {
		d := q.DropReasons
		sections = append(sections, ui.Section{Title: "Scheduler drops · since start", Lines: []string{
			fmt.Sprintf("Resources %d · FIFO full %d · arch %d", d[worker.InsufficientResources], d[worker.QueueFull], d[worker.UnsupportedArchitecture]),
			fmt.Sprintf("Container %d · no target %d · off %d", d[worker.ContainerError], d[worker.NoOffloadTarget], d[worker.OffloadingDisabled]),
		}})
		rows -= 4
	}
	if rows >= 3 && len(c.Pools) > 0 {
		n := min(len(c.Pools), rows-2, 5)
		lines := make([]string, n)
		for i, p := range c.Pools[:n] {
			lines[i] = fmt.Sprintf("%d busy · %d warm   %s", p.Busy, p.Warm, cleanName(p.Function))
		}
		sections = append(sections, ui.Section{Title: fmt.Sprintf("Container pools · %d/%d", n, len(c.Pools)), Lines: lines})
	}
	return sections
}

func cleanName(name string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '?'
		}
		return r
	}, name)
}

func recentSection(width, limit int) ui.Section {
	recent := worker.Default.RecentInvocations()
	lines := make([]string, limit+1)
	// Keep outcome and elapsed time visible when a long function name is clipped.
	row := func(at, name, mode, route, result, elapsed, slo string) string {
		if width < 54 {
			return fmt.Sprintf("%-6s %9s  %s", result, elapsed, name)
		}
		if width < 68 {
			return fmt.Sprintf("%s  %-5s %-8s %-6s %9s  %s", at, mode, route, result, elapsed, name)
		}
		if chars := []rune(name); len(chars) > width-56 {
			name = string(chars[:width-57]) + "…"
		}
		return fmt.Sprintf("%-8s  %-*.*s  %-5s  %-10s  %-6s  %10s  %-5s", at, width-56, width-56, name, mode, route, result, elapsed, slo)
	}
	lines[0] = row("Time", "Function", "Mode", "Route", "Result", "Elapsed", "SLO")
	if len(recent) == 0 {
		lines[1] = "Waiting for the first completion…"
	}
	for i, v := range recent[:min(limit, len(recent))] {
		mode, route, result, slo := "sync", "cold", "OK", "—"
		if v.Async {
			mode = "async"
		}
		if v.Warm {
			route = "warm"
		}
		if v.Remote {
			route = "remote"
			if v.Async {
				result = "ACK"
			}
		}
		if v.Failed {
			result = "FAIL"
		}
		if v.Dropped {
			result = "DROP"
			route = map[worker.DropReason]string{worker.InsufficientResources: "capacity", worker.UnsupportedArchitecture: "arch", worker.QueueFull: "FIFO full", worker.ContainerError: "container", worker.NoOffloadTarget: "no target", worker.OffloadingDisabled: "disabled"}[v.Reason]
		}
		if v.SLOEvaluated {
			slo = "miss"
			if v.SLOMet {
				slo = "met"
			}
		}
		elapsed := v.Elapsed.Round(time.Microsecond).String()
		if v.Elapsed >= time.Second {
			elapsed = fmt.Sprintf("%.3fs", v.Elapsed.Seconds())
		}
		lines[i+1] = row(v.Finished.Format("15:04:05"), cleanName(v.Function), mode, route, result, elapsed, slo)
	}
	return ui.Section{Title: "Latest invocations · newest first", Lines: lines}
}

func usageLines(u *worker.ResourceUsage) []string {
	if u.Stale(time.Now()) {
		return []string{"Host measurements stale · last sample " + u.SampledAt.Format("15:04:05")}
	}
	cpu, ram := "—", "—"
	if u.CPU.Available {
		cpu = fmt.Sprintf("%.1f%%", u.CPU.Busy*100)
	}
	if u.MemoryAvailable {
		ram = fmt.Sprintf("%d / %d MiB", (u.Memory.TotalBytes-u.Memory.AvailableBytes)>>20, u.Memory.TotalBytes>>20)
	}
	memory := func(m worker.MemoryUsage) string {
		if m.Containers != m.Measured {
			return fmt.Sprintf("partial (%d/%d)", m.Measured, m.Containers)
		}
		return fmt.Sprintf("%.1f MiB", float64(m.Bytes)/(1<<20))
	}
	return []string{
		fmt.Sprintf("Host CPU %s · RAM %s · %s", cpu, ram, u.SampledAt.Format("15:04:05")),
		fmt.Sprintf("Container RAM · busy %s · warm %s", memory(u.Containers.Busy), memory(u.Containers.Warm)),
	}
}
