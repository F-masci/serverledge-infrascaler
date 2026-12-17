package power

import (
	"context"
	"fmt"
	"time"
)

// NodeState represents the lifecycle state of a node for power accounting.
type NodeState string

const (
	NodeStateProvisioning NodeState = "provisioning"
	NodeStateReady        NodeState = "ready"
	NodeStateDraining     NodeState = "draining"
	NodeStateStandby      NodeState = "standby"
)

// NodeSample is a point-in-time observation of a single node passed to its Meter.
// Model-based meters use State and CPUUtil/MemUtil; hardware/telemetry meters
// (e.g. RAPL, IPMI, Kepler, Prometheus) can use NodeName, RingID, ProviderID, or APIURL.
type NodeSample struct {
	NodeName   string
	RingID     string
	ProviderID string
	APIURL     string
	State      NodeState
	CPUUtil    float64
	MemUtil    float64
}

// Profile holds the parameters of the linear power model for a node or ring.
type Profile struct {
	IdleWatts    float64 `json:"idle_watts" yaml:"idle_watts"`
	BusyWatts    float64 `json:"busy_watts" yaml:"busy_watts"`
	BootWatts    float64 `json:"boot_watts" yaml:"boot_watts"`
	DrainWatts   float64 `json:"drain_watts" yaml:"drain_watts"`
	StandbyWatts float64 `json:"standby_watts" yaml:"standby_watts"`
}

// Validate checks that all power draw values are non-negative and BusyWatts >= IdleWatts.
func (p Profile) Validate() error {
	if p.IdleWatts < 0 || p.BusyWatts < 0 || p.BootWatts < 0 || p.DrainWatts < 0 || p.StandbyWatts < 0 {
		return fmt.Errorf("power watts must be >= 0")
	}
	if p.BusyWatts < p.IdleWatts {
		return fmt.Errorf("busy_watts (%v) must be >= idle_watts (%v)", p.BusyWatts, p.IdleWatts)
	}
	return nil
}

// Meter owns electrical energy accounting for a SINGLE node.
//
// Implementations can either:
//   - integrate a power model over time via Advance + IntervalEnergyKWh (e.g. LinearMeter), or
//   - read hardware/agent counters directly in IntervalEnergyKWh (e.g. RAPL, Kepler, smart PDU)
//     and leave Advance as a no-op.
//
// Implementations must be safe for concurrent use.
type Meter interface {
	// Advance notifies the node's meter of a lifecycle or load transition at timestamp now.
	// Hardware counter meters may implement this as a no-op.
	Advance(now time.Time, sample NodeSample)

	// IntervalEnergyKWh returns the electrical energy (in kWh) consumed by this node over
	// the current observation interval up to now. When reset is true, the interval
	// accumulator/baseline is reset for the next interval.
	IntervalEnergyKWh(ctx context.Context, now time.Time, sample NodeSample, reset bool) (float64, error)
}

// Factory creates a new per-node Meter instance when a node is first observed.
type Factory func() Meter

// Config selects and parameterizes the per-node Meter Factory for a ring.
type Config struct {
	Kind            string  // "linear" (default), "file", "rapl", "http", or "prometheus"
	Profile         Profile // used when Kind is "linear"
	FilePath        string  // counter file path when Kind is "file"
	FileScaleToKWh  float64 // raw -> kWh multiplier when Kind is "file" (defaults to Joules)
	RAPLPath        string  // used when Kind is "rapl"
	HTTPURL         string  // optional fixed endpoint when Kind is "http"
	HTTPPath        string  // per-node path (default "/energy") when Kind is "http"
	PrometheusURL   string  // Prometheus base URL when Kind is "prometheus"
	PrometheusQuery string  // optional PromQL template (default DefaultKeplerContainerQuery)
}

// NewFactory builds a per-node Meter Factory from cfg.
func NewFactory(cfg Config) (Factory, error) {
	switch cfg.Kind {
	case "", "linear":
		return LinearFactory(cfg.Profile), nil
	case "file":
		if cfg.FilePath == "" {
			return nil, fmt.Errorf("file path is required when power meter kind is %q", cfg.Kind)
		}
		return FileCounterFactory(cfg.FilePath, cfg.FileScaleToKWh), nil
	case "rapl":
		return RAPLFactory(cfg.RAPLPath), nil
	case "http":
		return HTTPCounterFactory(cfg.HTTPURL, cfg.HTTPPath, nil), nil
	case "prometheus":
		if cfg.PrometheusURL == "" {
			return nil, fmt.Errorf("prometheus base URL is required when power meter kind is %q", cfg.Kind)
		}
		return PrometheusFactory(cfg.PrometheusURL, cfg.PrometheusQuery, nil), nil
	default:
		return nil, fmt.Errorf("unsupported power meter kind %q (expected linear, file, rapl, http, or prometheus)", cfg.Kind)
	}
}
