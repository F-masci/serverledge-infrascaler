package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
	workercontract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

func TestWorkerMonitoring(t *testing.T) {
	requirePlatformProfile(t, "default")
	url := fmt.Sprintf("http://%s:%d", HOST, PORT)
	read := func() workercontract.Snapshot {
		t.Helper()
		res, err := http.Get(url + "/monitoring")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var s workercontract.Snapshot
		if res.StatusCode != 200 || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatal(res.Status)
		}
		if err := json.NewDecoder(res.Body).Decode(&s); err != nil {
			t.Fatal(err)
		}
		if s.InstanceID == "" || s.SchemaVersion != 1 || s.NodeID != node.LocalNode.Key || s.Stats.Pools == nil || s.SampledAt.Before(s.StartedAt) {
			t.Fatalf("bad snapshot: %+v", s)
		}
		return s
	}
	before := read()
	for _, async := range []bool{false, true} {
		req := &function.Request{Ctx: context.WithValue(context.Background(), "ReqId", fmt.Sprint("monitor-", async)), Arrival: time.Now(), Async: async, Fun: &function.Function{Name: "monitor-test", SupportedArchs: []string{"unsupported"}, CPUDemand: 1e9, MemoryMB: 128}}
		if async {
			scheduling.SubmitAsyncRequest(req)
		} else if _, err := scheduling.SubmitRequest(req); err != node.OutOfResourcesErr {
			t.Fatalf("expected drop: %v", err)
		}
	}
	after := read()
	a, b := after.Stats, before.Stats
	if a.DropReasons["unsupported_architecture"]-b.DropReasons["unsupported_architecture"] != 2 || a.WindowSize <= 0 || a.Local == nil || a.Forwarded == nil {
		t.Fatalf("unexpected worker monitoring data: %+v", a)
	}
	found := false
	for _, f := range a.Functions {
		if f.Function == "monitor-test" {
			found = f.Generation > 0 && f.Workload.Submissions >= 2 && f.Workload.Drops >= 2
		}
	}
	if !found || a.LifecycleWindowSize != max(1, a.WindowSize/4) {
		t.Fatal("missing function generation, workload or lifecycle window")
	}
	if a.Drops-b.Drops != 2 || a.SyncSubmissions-b.SyncSubmissions != 1 || a.AsyncSubmissions-b.AsyncSubmissions != 1 || a.HTTPReceived != b.HTTPReceived || a.InvocationsFail != b.InvocationsFail {
		t.Fatalf("before %+v after %+v", b, a)
	}
	again := read()
	if again.InstanceID != before.InstanceID || again.Stats.Drops != a.Drops {
		t.Fatal("read reset counters or identity")
	}
}
