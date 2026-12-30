package monitoring

import (
	"context"
	"net/http"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/power"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

const Path = "/monitoring"

var (
	workerStartedAt  = time.Now().UTC()
	workerInstanceID = shortuuid.New()
)

// Resolve the binary version once, including the revision for development builds.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
		return info.Main.Version
	}
	return "unknown"
}

var configuration = sync.OnceValue(func() *contract.Configuration {
	runtimes := make([]string, 0, len(container.RuntimeToInfo))
	for name := range container.RuntimeToInfo {
		runtimes = append(runtimes, name)
	}
	sort.Strings(runtimes)
	return &contract.Configuration{
		ForceCold: true, Expiration: config.GetInt(config.CONTAINER_EXPIRATION_TIME, 600),
		Cleanup:   config.GetInt(config.POOL_CLEANUP_PERIOD, 30),
		Policy:    config.GetString(config.SCHEDULING_POLICY, "default"),
		Profiling: config.GetBool(config.FUNCTION_PROFILING_ENABLED, false),
		Runtimes:  runtimes, Version: version(),
	}
})

// Handler returns the current worker snapshot.
func Handler(c echo.Context) error {
	id := node.LocalNode
	stats := buildStats(c.Request().Context(), node.Stats())
	if c.QueryParam("recent") == "true" {
		for _, v := range worker.Default.RecentInvocations() {
			item := contract.Invocation{
				Finished: v.Finished.UTC(),
				Function: v.Function,
				Async:    v.Async,
				Route:    "cold",
				Result:   "success",
				Elapsed:  v.Elapsed.Seconds(),
			}
			if v.Warm {
				item.Route = "warm"
			}
			if v.Remote {
				item.Route = "remote"
				if v.Async {
					item.Result = "accepted"
				}
			}
			if v.Failed {
				item.Result = "failed"
			}
			if v.Dropped {
				item.Result = "dropped"
				item.Route = ""
			}
			if v.SLOEvaluated {
				item.SLOMet = &v.SLOMet
			}
			stats.Recent = append(stats.Recent, item)
		}
	}
	now := time.Now().UTC()
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, contract.Snapshot{
		SchemaVersion: 1,
		Configuration: configuration(),
		InstanceID:    workerInstanceID,
		NodeID:        id.Key,
		Area:          id.Area,
		MachineTag:    id.MachineTag,
		Architecture:  id.Arch,
		StartedAt:     workerStartedAt,
		SampledAt:     now,
		UptimeSeconds: now.Sub(workerStartedAt).Seconds(),
		Stats:         stats,
	})
}

// Combine scheduler gauges, host measurements and bounded function summaries.
func buildStats(ctx context.Context, s worker.RuntimeStats) contract.Stats {
	usage := worker.Default.Usage()
	pools := make([]contract.Pool, len(s.Containers.Pools))
	for i, p := range s.Containers.Pools {
		pools[i] = contract.Pool{Function: p.Function, Busy: p.Busy, Warm: p.Warm}
		if usage != nil {
			if m, ok := usage.Pools[p.Function]; ok {
				memory := buildPoolMemory(m)
				pools[i].Memory = &memory
			}
		}
	}
	registry := worker.Default.RegistrySnapshot()
	v := contract.Stats{
		OffloadsByArea: registry.Destinations,
		AcceptedCold:   s.Scheduling.AcceptedCold,
		ResourceUsage:  buildUsage(usage), ProfileWindowSize: registry.ProfileWindowSize,
		Power:               buildPower(ctx),
		LifecycleWindowSize: registry.LifecycleWindowSize,
		Lifecycle:           buildContainers(registry.Containers),
		Functions:           make([]contract.Function, 0, len(registry.Functions)),
		QueueLength:         s.Scheduling.QueueLength, QueueCapacity: s.Scheduling.QueueCapacity,
		LocalDecisions: s.Scheduling.LocalDecisions, OffloadFailures: s.Scheduling.OffloadFailures,
		DropReasons: map[string]int64{
			"insufficient_resources":   s.Scheduling.DropReasons[worker.InsufficientResources],
			"unsupported_architecture": s.Scheduling.DropReasons[worker.UnsupportedArchitecture],
			"queue_full":               s.Scheduling.DropReasons[worker.QueueFull],
			"container_error":          s.Scheduling.DropReasons[worker.ContainerError],
			"no_offload_target":        s.Scheduling.DropReasons[worker.NoOffloadTarget],
			"offloading_disabled":      s.Scheduling.DropReasons[worker.OffloadingDisabled],
		},
		SLOEvaluated:     s.Executions.SLOMet + s.Executions.SLOViolated,
		SLOMet:           s.Executions.SLOMet,
		SLOViolated:      s.Executions.SLOViolated,
		WindowSize:       registry.WindowSize,
		HTTPReceived:     s.Admission.HTTPReceived,
		HTTPAdmitted:     s.Admission.HTTPAdmitted,
		DrainRejections:  s.Admission.DrainRejections,
		Draining:         s.Admission.Draining,
		InFlight:         s.Admission.InFlight,
		UsedCPUs:         s.Resources.UsedCPUs,
		TotalCPUs:        s.Resources.TotalCPUs,
		BusyMemMB:        s.Resources.BusyMemMB,
		WarmMemMB:        s.Resources.WarmMemMB,
		TotalMemMB:       s.Resources.TotalMemMB,
		BusyContainers:   s.Containers.BusyContainers,
		WarmContainers:   s.Containers.WarmContainers,
		SyncSubmissions:  s.Scheduling.SyncSubmissions,
		AsyncSubmissions: s.Scheduling.AsyncSubmissions,
		Drops:            s.Scheduling.Drops,
		Offloads:         s.Scheduling.Offloads,
		InvocationsOK:    s.Executions.InvocationsOK,
		InvocationsFail:  s.Executions.InvocationsFail,
		WarmStarts:       s.Executions.WarmStarts,
		ColdStarts:       s.Executions.ColdStarts,
		Pools:            pools,
	}
	for _, f := range registry.Functions {
		w := f.Workload
		v.Functions = append(v.Functions, contract.Function{
			Function: f.Name, Generation: f.Generation, Profile: buildProfile(f.Profile),
			Workload: contract.Workload{
				Accepted: w.Accepted, AcceptedCold: w.AcceptedCold,
				Submissions: w.Submissions, Successes: w.Successes, Failures: w.Failures,
				WarmStarts: w.WarmStarts, ColdStarts: w.ColdStarts, Drops: w.Drops,
				Offloads: w.Offloads, OffloadFailures: w.OffloadFailures,
			},
			Containers: buildContainers(f.Containers),
		})
	}
	setTimings(&v, &registry)
	return v
}

func buildPower(ctx context.Context) *contract.Power {
	meter := power.Default()
	if meter == nil {
		return nil
	}
	r := meter.Read(ctx)
	p := &contract.Power{
		Available:    r.Available,
		Method:       string(r.Method),
		Profile:      r.Profile,
		PowerWatts:   r.PowerWatts,
		EnergyJoules: r.EnergyJoules,
		EnergyKWh:    r.EnergyKWh,
		PUE:          r.PUE,
		SampledAt:    r.SampledAt,
		Error:        r.Error,
	}
	if r.Breakdown != nil {
		p.Breakdown = &contract.PowerBreakdown{
			BaseWatts:   r.Breakdown.BaseWatts,
			CPUWatts:    r.Breakdown.CPUWatts,
			MemoryWatts: r.Breakdown.MemoryWatts,
			IOWatts:     r.Breakdown.IOWatts,
		}
	}
	return p
}
