package power

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const joulesPerKWh = 3_600_000.0

// HTTPCounterMeter pulls a cumulative hardware/agent energy counter over HTTP.
//
// By default it fetches JSON ({"energy_kwh": ...} or {"energy_joules": ...}) from
// EndpointURL or sample.APIURL+Path. Specialized HTTP meters (such as Prometheus/Kepler)
// reuse this type by customizing BuildURL and ParseKWh.
type HTTPCounterMeter struct {
	EndpointURL string
	Path        string
	Client      *http.Client
	BuildURL    func(sample NodeSample) (string, error)
	ParseKWh    func(r io.Reader) (float64, bool, error) // (kwh, hasValue, err)

	mu          sync.Mutex
	initialized bool
	lastKWh     float64
}

type httpEnergyPayload struct {
	EnergyKWh    *float64 `json:"energy_kwh"`
	EnergyJoules *float64 `json:"energy_joules"`
}

// NewHTTPCounterMeter builds an HTTPCounterMeter for JSON energy endpoints.
// If endpointURL is empty, requests target strings.TrimRight(sample.APIURL, "/") + path.
func NewHTTPCounterMeter(endpointURL, path string, client *http.Client) *HTTPCounterMeter {
	if path == "" {
		path = "/energy"
	}
	if client == nil {
		client = &http.Client{Timeout: 3 * time.Second}
	}
	return &HTTPCounterMeter{
		EndpointURL: endpointURL,
		Path:        path,
		Client:      client,
	}
}

// HTTPCounterFactory returns a Factory creating independent HTTPCounterMeter instances per node.
func HTTPCounterFactory(endpointURL, path string, client *http.Client) Factory {
	return func() Meter {
		return NewHTTPCounterMeter(endpointURL, path, client)
	}
}

// Advance is a no-op because remote hardware/agent counters integrate continuously.
func (m *HTTPCounterMeter) Advance(_ time.Time, _ NodeSample) {}

// IntervalEnergyKWh pulls the remote cumulative counter and returns the kWh delta
// since the previous baseline. The first read establishes the baseline and returns 0.
func (m *HTTPCounterMeter) IntervalEnergyKWh(ctx context.Context, _ time.Time, sample NodeSample, reset bool) (float64, error) {
	targetURL, err := m.resolveURL(sample)
	if err != nil {
		return 0, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, err
	}
	client := m.Client
	if client == nil {
		client = &http.Client{Timeout: 3 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("energy endpoint %s returned status %d", targetURL, resp.StatusCode)
	}

	parser := m.ParseKWh
	if parser == nil {
		parser = parseDefaultJSONEnergy
	}
	currentKWh, ok, err := parser(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("parse energy payload from %s: %w", targetURL, err)
	}
	if !ok {
		return 0, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.initialized {
		m.lastKWh = currentKWh
		m.initialized = true
		return 0, nil
	}

	delta := currentKWh - m.lastKWh
	if delta < 0 {
		// Remote counter reset (e.g. container/device reboot).
		delta = currentKWh
	}
	if reset {
		m.lastKWh = currentKWh
	}
	return delta, nil
}

func (m *HTTPCounterMeter) resolveURL(sample NodeSample) (string, error) {
	if m.BuildURL != nil {
		return m.BuildURL(sample)
	}
	if m.EndpointURL != "" {
		return m.EndpointURL, nil
	}
	if sample.APIURL == "" {
		return "", fmt.Errorf("no endpoint URL or node APIURL available for node %q", sample.NodeName)
	}
	return strings.TrimRight(sample.APIURL, "/") + "/" + strings.TrimLeft(m.Path, "/"), nil
}

func parseDefaultJSONEnergy(r io.Reader) (float64, bool, error) {
	var payload httpEnergyPayload
	if err := json.NewDecoder(r).Decode(&payload); err != nil {
		return 0, false, err
	}
	switch {
	case payload.EnergyKWh != nil:
		return *payload.EnergyKWh, true, nil
	case payload.EnergyJoules != nil:
		return *payload.EnergyJoules / joulesPerKWh, true, nil
	default:
		return 0, false, fmt.Errorf("missing energy_kwh and energy_joules")
	}
}
