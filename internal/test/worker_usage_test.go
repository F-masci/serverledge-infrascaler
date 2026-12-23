package test

import (
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/profiling"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

func TestWorkerCPUIntervals(t *testing.T) {
	a := profiling.NodeResourceSnapshot{ReadAt: time.Now(), CPUAvailable: true, CPU: profiling.NodeCPUStatSnapshot{AvailableCPUs: 4, UserTicks: 100}}
	b := a
	b.ReadAt = a.ReadAt.Add(time.Second)
	b.CPU.UserTicks += 25
	b.CPU.GuestTicks += 15
	b.CPU.KernelTicks += 15
	b.CPU.IdleTicks += 50
	b.CPU.IOWaitTicks += 10
	if v := worker.CPUUsageBetween(a, b); !v.Available || v.Busy != 0.4 || v.IOWait != 0.1 || v.Interval != time.Second {
		t.Fatal(v)
	}
	if worker.CPUUsageBetween(profiling.NodeResourceSnapshot{}, b).Available {
		t.Fatal("missing baseline")
	}
	b.CPU.UserTicks = 1
	if worker.CPUUsageBetween(a, b).Available {
		t.Fatal("counter reset")
	}
}

func TestWorkerProfileWindow(t *testing.T) {
	store := worker.NewStoreWithWindows(2, 1)
	p := &profiling.InvocationResourceProfile{Enabled: true, Collected: true, Valid: true, ExclusiveContainer: true, ProfilingTotalOverheadMs: 1.5}
	e := worker.Execution{Function: "fn", Success: true, Warm: true, ConfiguredCPUs: 2, Duration: 1, Profile: p}
	for _, ms := range []uint64{900, 200, 300} {
		p.CPUUsageUserDeltaNs = ms * 1e6
		p.PageFaultsAvailable = ms == 300
		store.RecordExecution(e)
	}
	p.Valid = false
	store.RecordExecution(e)
	v := store.RegistrySnapshot().Functions[0].Profile
	if v.Valid != 3 || v.Invalid != 1 || v.User.Count != 2 || v.MeanCores != 0.25 || v.MeanEfficiency != 0.125 || v.PageFaults.Count != 1 || v.Overhead.Mean() != 1500*time.Microsecond {
		t.Fatal(v)
	}
}
