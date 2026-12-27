package test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/api/monitoring"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/scheduling/policy"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	contract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

// A forced invocation must bypass warm reuse even when dequeued after a CPU shortage.
func TestForcedColdScheduling(t *testing.T) {
	requirePlatformProfile(t, "executor")
	var created, removed atomic.Int32
	var failStart, failRemoval atomic.Bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/images/json"):
			io.WriteString(w, `[{"RepoTags":["grussorusso/serverledge-python314"]}]`)
		case strings.HasSuffix(r.URL.Path, "/containers/create"):
			w.WriteHeader(201)
			fmt.Fprintf(w, `{"Id":"id%d"}`, created.Add(1))
		case strings.HasSuffix(r.URL.Path, "/json"):
			io.WriteString(w, `{"Name":"test"}`)
		case strings.HasSuffix(r.URL.Path, "/start"):
			if failStart.Load() {
				http.Error(w, "failed to start", 500)
				return
			}
			w.WriteHeader(204)
		case r.Method == "DELETE":
			if failRemoval.Load() {
				http.Error(w, "remove failed", 500)
				return
			}
			removed.Add(1)
			w.WriteHeader(204)
		default:
			t.Errorf("unexpected Docker request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer api.Close()
	t.Setenv("DOCKER_HOST", api.URL)
	t.Setenv("DOCKER_API_VERSION", "1.47")
	t.Setenv("DOCKER_TLS_VERIFY", "")
	container.InitDockerContainerFactory()
	config.Set(config.POOL_CPUS, 2.0)
	config.Set(config.POOL_MEMORY_MB, 1024)
	config.Set(config.SCHEDULER_QUEUE_CAPACITY, 4)
	node.LocalResources.Init()
	node.LocalNode.Arch = "amd64"
	p := policy.New("localonly")
	p.Init()
	f := &function.Function{Name: "probe", Runtime: "python314", MemoryMB: 128, CPUDemand: 1, MaxConcurrency: 2, SupportedArchs: []string{"amd64"}}
	submit := func(force bool) chan policy.Decision {
		ch := make(chan policy.Decision, 1)
		p.OnArrival(&policy.Request{Request: &function.Request{Ctx: context.WithValue(context.Background(), "ReqId", "probe"), Arrival: time.Now(), Fun: f, ForceCold: force}, Reply: ch})
		return ch
	}
	receive := func(ch chan policy.Decision, warm, forced bool) *container.Container {
		t.Helper()
		select {
		case d := <-ch:
			if d.Action != policy.ExecuteLocal || d.Warm != warm || d.Container == nil || d.Container.SingleUse != forced || d.Container.Docker == nil {
				t.Fatalf("unexpected decision %+v", d)
			}
			return d.Container
		case <-time.After(3 * time.Second):
			t.Fatal("missing decision")
			return nil
		}
	}
	finish := func(c *container.Container) { node.HandleCompletion(c, f); p.OnCompletion(f, nil) }
	original := receive(submit(false), false, false)
	checkDockerTimings(t, original.Docker)
	finish(original)
	first := receive(submit(true), false, true)
	second := receive(submit(true), false, true)
	pending := submit(true)
	if len(pending) != 0 {
		t.Fatal("CPU reservation bypassed")
	}
	finish(first)
	third := receive(pending, false, true)
	finish(second)
	ordinary := receive(submit(false), true, false)
	if ordinary != original {
		t.Fatal("forced container shared or warm container lost")
	}
	finish(ordinary)
	failRemoval.Store(true)
	finish(third)
	_, warm := node.StatusSnapshot()
	if warm[f.Name] != 1 || node.LocalResources.FreeMemory() != 768 || node.LocalResources.AvailableCPUs() != 2 {
		t.Fatal("failed removal must retain only RAM and stay outside the warm pool")
	}
	failRemoval.Store(false)
	node.DeleteExpiredContainer()
	if count, err := node.PrewarmInstances(f, 1, false); err != nil || count != 1 {
		t.Fatalf("prewarm: %d, %v", count, err)
	}
	prewarmed := <-submit(false)
	if !prewarmed.Warm || prewarmed.Container.Docker != nil || prewarmed.Container.SingleUse {
		t.Fatal("prewarming must not produce a cold sample")
	}
	finish(prewarmed.Container)
	failStart.Store(true)
	if d := <-submit(true); d.Action != policy.Drop {
		t.Fatal("failed start should release the reservation and drop the request")
	}
	if created.Load() != 6 || removed.Load() != 4 || node.LocalResources.FreeMemory() != 768 || node.LocalResources.AvailableCPUs() != 2 {
		t.Fatalf("created=%d removed=%d resources=%v", created.Load(), removed.Load(), &node.LocalResources)
	}
}

// Exercise the same registry and JSON projection as GET /monitoring.
func checkDockerTimings(t *testing.T, docker *worker.DockerTiming) {
	t.Helper()
	for _, warm := range []bool{false, true} {
		timing := worker.LocalTiming{Response: time.Second}
		if !warm {
			timing.Docker = docker
		}
		worker.Default.RecordExecution(worker.Execution{Function: "probe", Warm: warm, Success: true, Timing: timing})
	}
	rec := httptest.NewRecorder()
	ctx := echo.New().NewContext(httptest.NewRequest(http.MethodGet, monitoring.Path, nil), rec)
	if err := monitoring.Handler(ctx); err != nil {
		t.Fatal(err)
	}
	var snap contract.Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	local := snap.Stats.Local
	if len(local) != 2 || local[0].Warm || !local[1].Warm || local[1].Docker != nil {
		t.Fatalf("unexpected warm/cold timing windows: %+v", local)
	}
	d := local[0].Docker
	if d == nil || d.Create.Count != 1 || d.Start.Sum != docker.Start.Seconds() || d.CodeCopy.Count != 1 || d.ImagePulls != 0 {
		t.Fatalf("unexpected Docker timings: %+v", d)
	}
}
