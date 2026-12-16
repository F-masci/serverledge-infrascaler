package test

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
)

func TestFileCounterAndRAPLMeterDeltaWrapAndReset(t *testing.T) {
	dir := t.TempDir()
	energyPath := filepath.Join(dir, "energy_uj")
	maxRangePath := filepath.Join(dir, "max_energy_range_uj")

	if err := os.WriteFile(maxRangePath, []byte("10000000\n"), 0o600); err != nil {
		t.Fatalf("write max_range: %v", err)
	}
	if err := os.WriteFile(energyPath, []byte("2000000\n"), 0o600); err != nil {
		t.Fatalf("write initial energy: %v", err)
	}

	m := power.NewRAPLMeter(dir)
	sample := power.NodeSample{NodeName: "n1", State: power.NodeStateReady}
	m.Advance(time.Now(), sample)

	// 1. First read establishes baseline -> 0 kWh.
	kwh, err := m.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || kwh != 0 {
		t.Fatalf("expected baseline (0, nil), got (%v, %v)", kwh, err)
	}

	// 2. Normal monotonic increment: +3_600_000 uJ = 3.6 J = 1e-6 kWh.
	if err := os.WriteFile(energyPath, []byte("5600000\n"), 0o600); err != nil {
		t.Fatalf("write second energy: %v", err)
	}
	kwh, err = m.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if math.Abs(kwh-1e-6) > 1e-12 {
		t.Fatalf("expected 1e-6 kWh, got %.12f", kwh)
	}

	// 3. Wrap-around across max_energy_range_uj (10_000_000):
	//    from 5_600_000 -> 10_000_000 (+4_400_000) + 2_800_000 = 7_200_000 uJ = 2e-6 kWh.
	if err := os.WriteFile(energyPath, []byte("2800000\n"), 0o600); err != nil {
		t.Fatalf("write wrapped energy: %v", err)
	}
	kwh, err = m.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil {
		t.Fatalf("unexpected wrap error: %v", err)
	}
	if math.Abs(kwh-2e-6) > 1e-12 {
		t.Fatalf("expected 2e-6 kWh after wrap-around, got %.12f", kwh)
	}

	// 4. Plain FileCounterMeter without MaxRangePath handles host counter reset.
	plain := power.NewFileCounterMeter(energyPath, 0)
	if _, err := plain.IntervalEnergyKWh(context.Background(), time.Now(), sample, true); err != nil {
		t.Fatalf("baseline error: %v", err)
	}
	if err := os.WriteFile(energyPath, []byte("1800000\n"), 0o600); err != nil {
		t.Fatalf("write reset energy: %v", err)
	}
	kwh, err = plain.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil {
		t.Fatalf("reset error: %v", err)
	}
	if math.Abs(kwh-0.5) > 1e-9 {
		t.Fatalf("expected 0.5 kWh (1_800_000 J / 3_600_000), got %.9f", kwh)
	}
}

func TestHTTPCounterAndPrometheusMeters(t *testing.T) {
	// 1. JSON HTTP energy endpoint (per-node APIURL + /energy).
	var step atomic.Int32
	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch step.Add(1) {
		case 1:
			_, _ = w.Write([]byte(`{"energy_joules": 3600000}`))
		case 2:
			_, _ = w.Write([]byte(`{"energy_joules": 7200000}`))
		case 3:
			_, _ = w.Write([]byte(`{"energy_kwh": 3.5}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(jsonSrv.Close)

	httpMeter := power.NewHTTPCounterMeter("", "/energy", jsonSrv.Client())
	sample := power.NodeSample{NodeName: "w1", APIURL: jsonSrv.URL}
	httpMeter.Advance(time.Now(), sample)

	kwh, err := httpMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || kwh != 0 {
		t.Fatalf("expected baseline (0, nil), got (%v, %v)", kwh, err)
	}
	kwh, err = httpMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || math.Abs(kwh-1.0) > 1e-9 {
		t.Fatalf("expected 1.0 kWh delta, got (%v, %v)", kwh, err)
	}
	kwh, err = httpMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true)
	if err != nil || math.Abs(kwh-1.5) > 1e-9 {
		t.Fatalf("expected 1.5 kWh delta (3.5 - 2.0), got (%v, %v)", kwh, err)
	}
	if _, err := httpMeter.IntervalEnergyKWh(context.Background(), time.Now(), sample, true); err == nil {
		t.Fatal("expected HTTP 500 to return error")
	}

	// 2. Prometheus / Kepler HTTP API (/api/v1/query).
	var promStep atomic.Int32
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch promStep.Add(1) {
		case 1:
			// Empty result before first scrape -> returns (0, nil) without setting baseline.
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		case 2:
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"result":[{"value":[1700000000,"3600000"]}]}}`)
		case 3:
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"result":[{"value":[1700000010,"5400000"]}]}}`)
		default:
			_, _ = w.Write([]byte(`{"status":"error"}`))
		}
	}))
	t.Cleanup(promSrv.Close)

	promMeter := power.NewPrometheusMeter(promSrv.URL, "", promSrv.Client())
	promSample := power.NodeSample{NodeName: "w1", ProviderID: "cid-123"}

	kwh, err = promMeter.IntervalEnergyKWh(context.Background(), time.Now(), promSample, true)
	if err != nil || kwh != 0 {
		t.Fatalf("expected empty prom scrape (0, nil), got (%v, %v)", kwh, err)
	}
	kwh, err = promMeter.IntervalEnergyKWh(context.Background(), time.Now(), promSample, true)
	if err != nil || kwh != 0 {
		t.Fatalf("expected prom baseline (0, nil), got (%v, %v)", kwh, err)
	}
	kwh, err = promMeter.IntervalEnergyKWh(context.Background(), time.Now(), promSample, true)
	if err != nil || math.Abs(kwh-0.5) > 1e-9 {
		t.Fatalf("expected 0.5 kWh delta (1.8MJ), got (%v, %v)", kwh, err)
	}
	if _, err := promMeter.IntervalEnergyKWh(context.Background(), time.Now(), promSample, true); err == nil {
		t.Fatal("expected status=error from Prometheus to return error")
	}
}

func TestPowerNewFactoryValidationAndCreation(t *testing.T) {
	validConfigs := []power.Config{
		{Kind: "", Profile: power.Profile{IdleWatts: 10, BusyWatts: 50}},
		{Kind: "linear", Profile: power.Profile{IdleWatts: 10, BusyWatts: 50}},
		{Kind: "file", FilePath: "/tmp/energy"},
		{Kind: "rapl", RAPLPath: "/tmp/energy_uj"},
		{Kind: "http", HTTPPath: "/energy"},
		{Kind: "prometheus", PrometheusURL: "http://127.0.0.1:9090"},
	}
	for _, cfg := range validConfigs {
		factory, err := power.NewFactory(cfg)
		if err != nil {
			t.Fatalf("NewFactory(%q) failed: %v", cfg.Kind, err)
		}
		if factory() == nil {
			t.Fatalf("NewFactory(%q) returned nil meter", cfg.Kind)
		}
	}

	invalidConfigs := []power.Config{
		{Kind: "file"},
		{Kind: "prometheus"},
		{Kind: "unknown-meter"},
	}
	for _, cfg := range invalidConfigs {
		if _, err := power.NewFactory(cfg); err == nil {
			t.Fatalf("expected NewFactory(%q) to fail", cfg.Kind)
		}
	}
}
