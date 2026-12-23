package test

import (
	"sync"
	"testing"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
)

func TestIndependentResourceChecks(t *testing.T) {
	target := &middleware.ProxyTarget{Name: "resource-check-test"}
	fun := &function.Function{Name: "test", MemoryMB: 128, CPUDemand: 0.5}

	for _, tc := range []struct {
		name            string
		memory          int64
		cpu             float64
		memoryOK, cpuOK bool
	}{
		{"CPU exhausted", 256, 0, true, false},
		{"memory exhausted", 0, 2, false, true},
		{"exact capacity", 128, 0.5, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topology.NodeMetrics.Update(target.Name, tc.memory, 1024, 1, tc.cpu)
			if got := (&topology.DefaultMemoryChecker{}).HasEnoughMemory(target, fun); got != tc.memoryOK {
				t.Fatalf("memory admission = %v", got)
			}
			if got := (&topology.DefaultCPUChecker{}).HasEnoughCPU(target, fun); got != tc.cpuOK {
				t.Fatalf("CPU admission = %v", got)
			}
		})
	}
}

// Concurrent reservations must debit both resources exactly once per invocation.
func TestLBConcurrentReservations(t *testing.T) {
	const count = 64
	name := t.Name()
	resources := topology.NodeMetrics
	resources.Update(name, 1024, 1024, 1, 16)
	t.Cleanup(func() { resources.Remove(name) })
	var wg sync.WaitGroup
	for range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resources.Reserve(name, 16, 0.25, 0)
		}()
	}
	wg.Wait()
	got, ok := resources.GetMetric(name)
	if !ok || got.FreeMemoryMB != 0 || got.FreeCPU != 0 || got.TotalMemoryMB != 1024 {
		t.Fatalf("unexpected capacity after %d reservations: %+v", count, got)
	}
}
