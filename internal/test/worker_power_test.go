package test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/api/monitoring"
	icpower "github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/power"
	workercontract "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

func powerAlmostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestWorkerPowerLinearEstimator(t *testing.T) {
	est, err := power.NewLinearEstimator(20, 60)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	w0, _, _ := est.Estimate(power.Sample{CPUUtil: 0})
	w50, _, _ := est.Estimate(power.Sample{CPUUtil: 0.5})
	w100, _, _ := est.Estimate(power.Sample{CPUUtil: 1.5}) // clamped to 1.0

	if !powerAlmostEqual(w0, 20, 1e-6) || !powerAlmostEqual(w50, 40, 1e-6) || !powerAlmostEqual(w100, 60, 1e-6) {
		t.Fatalf("unexpected linear estimates: w0=%v w50=%v w100=%v", w0, w50, w100)
	}
}

func TestWorkerPowerNonlinearEstimator(t *testing.T) {
	est, err := power.NewNonlinearEstimator(20, 60, 1.4)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	w0, _, _ := est.Estimate(power.Sample{CPUUtil: 0})
	w50, _, _ := est.Estimate(power.Sample{CPUUtil: 0.5})
	w100, _, _ := est.Estimate(power.Sample{CPUUtil: 1.0})

	expected50 := 20 + 40*(2*0.5-math.Pow(0.5, 1.4))
	if !powerAlmostEqual(w0, 20, 1e-6) || !powerAlmostEqual(w50, expected50, 1e-6) || !powerAlmostEqual(w100, 60, 1e-6) {
		t.Fatalf("unexpected nonlinear estimates: w0=%v w50=%v (want %v) w100=%v", w0, w50, expected50, w100)
	}
	if w50 <= 40 {
		t.Fatalf("Fan-Barroso curve at u=0.5 must be > linear midpoint 40W, got %v", w50)
	}
}

func TestWorkerPowerSPECpowerEstimatorGCPN2(t *testing.T) {
	cfg := power.DefaultConfig()
	cfg.Method = power.SourceSPECpower
	cfg.Profile = "gcp:n2-standard-4"

	est, err := power.NewSPECpowerEstimator(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 4 vCPUs at 50% CPU => 4 * 2.75 = 11.0 W, plus 16 GiB * 0.392 = 6.272 W => 17.272 W
	w, brk, err := est.Estimate(power.Sample{CPUUtil: 0.5, MemTotalGB: 16})
	if err != nil {
		t.Fatalf("estimate failed: %v", err)
	}
	want := 4*2.75 + 16*power.DefaultMemWattsGB
	if !powerAlmostEqual(w, want, 1e-4) {
		t.Fatalf("got %v W, want %v W", w, want)
	}
	if brk == nil || !powerAlmostEqual(brk.BaseWatts, 4*0.74, 1e-4) || !powerAlmostEqual(brk.MemoryWatts, 16*power.DefaultMemWattsGB, 1e-4) {
		t.Fatalf("unexpected breakdown: %+v", brk)
	}

	if p, ok := power.LookupGCPProfile("n2-standard-32"); !ok || p.Name != "gcp:n2-standard-32" {
		t.Fatalf("expected n2-standard-32 fallback profile, got ok=%v prof=%+v", ok, p)
	}
}

func TestWorkerPowerResourceEstimator(t *testing.T) {
	est, err := power.NewResourceEstimator(power.Config{
		BaseWatts:        10,
		CPUWattsPerUtil:  40,
		MemWattsPerGB:    0.5,
		DiskWattsPerMBps: 0.1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	w, brk, err := est.Estimate(power.Sample{
		CPUUtil:      0.5,
		MemUsedGB:    8,
		DiskReadMBs:  15,
		DiskWriteMBs: 5,
	})
	if err != nil {
		t.Fatalf("estimate failed: %v", err)
	}
	if !powerAlmostEqual(w, 36.0, 1e-6) || brk == nil || !powerAlmostEqual(brk.IOWatts, 2.0, 1e-6) {
		t.Fatalf("got w=%v brk=%+v, want 36 W (io=2 W)", w, brk)
	}
}

func TestWorkerPowerEstimatorMeterIntegrationAndPUE(t *testing.T) {
	est, _ := power.NewLinearEstimator(10, 30)
	m := power.NewEstimatorMeter(est, 1.1)

	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	now := t0
	m.SetClock(func() time.Time { return now })

	if r := m.Read(context.Background()); r.Available {
		t.Fatalf("expected Available=false before first sample")
	}

	m.Update(power.Sample{Timestamp: t0, CPUUtil: 0.0}) // 10 * 1.1 = 11 W
	now = t0.Add(10 * time.Second)
	m.Update(power.Sample{Timestamp: now, CPUUtil: 1.0}) // 30 * 1.1 = 33 W
	// Trapezoidal over 10s: 0.5 * (11 + 33) * 10 = 220 J

	now = t0.Add(20 * time.Second)
	// Read 10s later holds 33 W: +330 J => total 550 J
	r := m.Read(context.Background())
	if !r.Available {
		t.Fatalf("expected Available=true")
	}
	if !powerAlmostEqual(r.PowerWatts, 33.0, 1e-4) {
		t.Fatalf("got power=%v W, want 33.0 W", r.PowerWatts)
	}
	if !powerAlmostEqual(r.EnergyJoules, 550.0, 1e-3) {
		t.Fatalf("got energy=%v J, want 550.0 J", r.EnergyJoules)
	}
	if !powerAlmostEqual(r.EnergyKWh, 550.0/3_600_000.0, 1e-9) {
		t.Fatalf("got energy_kwh=%v, want %v", r.EnergyKWh, 550.0/3_600_000.0)
	}
}

func TestWorkerPowerRAPLMeterAndWrapAround(t *testing.T) {
	dir := t.TempDir()
	energyFile := filepath.Join(dir, "energy_uj")
	maxFile := filepath.Join(dir, "max_energy_range_uj")

	if err := os.WriteFile(maxFile, []byte("100000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(energyFile, []byte("90000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	m := power.NewRAPLMeter(dir, 1.0)
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	now := t0
	m.SetClock(func() time.Time { return now })

	r0 := m.Read(context.Background())
	if !r0.Available || !powerAlmostEqual(r0.EnergyJoules, 0, 1e-6) {
		t.Fatalf("unexpected initial RAPL reading: %+v", r0)
	}

	if err := os.WriteFile(energyFile, []byte("5000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	now = t0.Add(3 * time.Second)
	r1 := m.Read(context.Background())
	if !r1.Available || !powerAlmostEqual(r1.EnergyJoules, 15.0, 1e-4) || !powerAlmostEqual(r1.PowerWatts, 5.0, 1e-4) {
		t.Fatalf("unexpected post-wrap RAPL reading: %+v", r1)
	}
}

func TestWorkerPowerAutoFallbackWhenRAPLMissing(t *testing.T) {
	cfg := power.DefaultConfig()
	cfg.Method = power.SourceAuto
	cfg.RAPLPath = filepath.Join(t.TempDir(), "missing-rapl")

	m, err := power.NewMeter(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	r := m.Read(context.Background())
	if r.Method != power.SourceSPECpower || r.Profile != power.DefaultGCPProfile {
		t.Fatalf("expected fallback to specpower/%s, got %s/%s", power.DefaultGCPProfile, r.Method, r.Profile)
	}
}

func TestWorkerPowerConcurrentUpdateAndRead(t *testing.T) {
	cfg := power.DefaultConfig()
	cfg.Method = power.SourceSPECpower
	m, err := power.NewMeter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				m.Update(power.Sample{CPUUtil: float64(j%10) / 10.0, MemTotalGB: 16, VCPUs: 4})
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = m.Read(context.Background())
			}
		}()
	}
	wg.Wait()
}

func TestGetPowerConsumptionDisabled(t *testing.T) {
	prev := power.Default()
	defer power.SetDefault(prev)
	power.SetDefault(nil)

	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/power", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	if err := api.GetPowerConsumption(c); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got status %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestGetPowerConsumptionAndInfraControllerCompatibility(t *testing.T) {
	prev := power.Default()
	defer power.SetDefault(prev)

	cfg := power.DefaultConfig()
	cfg.Method = power.SourceSPECpower
	cfg.Profile = "gcp:n2-standard-4"
	meter, err := power.NewMeter(cfg)
	if err != nil {
		t.Fatalf("NewMeter failed: %v", err)
	}
	meter.Update(power.Sample{
		Timestamp:  time.Now().UTC().Add(-2 * time.Second),
		CPUUtil:    0.5,
		MemTotalGB: 16,
		VCPUs:      4,
	})
	meter.Update(power.Sample{
		Timestamp:  time.Now().UTC(),
		CPUUtil:    0.5,
		MemTotalGB: 16,
		VCPUs:      4,
	})
	power.SetDefault(meter)

	e := echo.New()
	e.GET("/power", api.GetPowerConsumption)
	ts := httptest.NewServer(e)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/power")
	if err != nil {
		t.Fatalf("GET /power failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got status %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("got Cache-Control %q, want no-store", got)
	}

	var reading power.Reading
	if err := json.NewDecoder(resp.Body).Decode(&reading); err != nil {
		t.Fatalf("decode reading: %v", err)
	}
	if !reading.Available || reading.Method != power.SourceSPECpower || reading.PowerWatts <= 0 || reading.EnergyKWh <= 0 {
		t.Fatalf("unexpected reading: %+v", reading)
	}

	icMeter := icpower.NewHTTPCounterMeter("", "/power", ts.Client())
	sample := icpower.NodeSample{NodeName: "worker-1", APIURL: ts.URL}

	e0, err := icMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || e0 != 0 {
		t.Fatalf("baseline read: e=%v err=%v", e0, err)
	}
	time.Sleep(25 * time.Millisecond)
	e1, err := icMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || e1 <= 0 {
		t.Fatalf("second read: expected positive kWh delta, got e=%v err=%v", e1, err)
	}
}

func TestMonitoringIncludesPowerInDefaultSnapshot(t *testing.T) {
	prev := power.Default()
	defer power.SetDefault(prev)

	cfg := power.DefaultConfig()
	cfg.Method = power.SourceSPECpower
	cfg.Profile = "gcp:n2-standard-4"
	meter, err := power.NewMeter(cfg)
	if err != nil {
		t.Fatalf("NewMeter failed: %v", err)
	}
	meter.Update(power.Sample{
		Timestamp:  time.Now().UTC(),
		CPUUtil:    0.25,
		MemTotalGB: 16,
		VCPUs:      4,
	})
	power.SetDefault(meter)

	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, monitoring.Path, nil)
	rec := httptest.NewRecorder()
	if err := monitoring.Handler(e.NewContext(req, rec)); err != nil {
		t.Fatalf("monitoring.Handler failed: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200", rec.Code)
	}

	var snap workercontract.Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.Stats.Power == nil || !snap.Stats.Power.Available || snap.Stats.Power.Method != string(power.SourceSPECpower) || snap.Stats.Power.PowerWatts <= 0 {
		t.Fatalf("unexpected stats.power in /monitoring: %+v", snap.Stats.Power)
	}
	if len(snap.Stats.Recent) != 0 {
		t.Fatalf("expected default /monitoring snapshot without recent invocations")
	}
}
