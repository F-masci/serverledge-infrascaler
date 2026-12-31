package power

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	joulesPerKWh      = 3_600_000.0
	microJoulesPerJ   = 1_000_000.0
	DefaultPUE        = 1.0
	DefaultExponentR  = 1.4
	DefaultMemWattsGB = 0.392
	DefaultIdleWatts  = 20.0
	DefaultBusyWatts  = 60.0
)

// SourceKind identifies the power measurement or estimation methodology.
type SourceKind string

const (
	SourceAuto      SourceKind = "auto"
	SourceRAPL      SourceKind = "rapl"
	SourceCCF       SourceKind = "ccf"
	SourceSPECpower SourceKind = "specpower"
	SourceNonlinear SourceKind = "nonlinear"
	SourceLinear    SourceKind = "linear"
	SourceResource  SourceKind = "resource"
)

// Sample holds guest-observable OS metrics collected over the latest sampling interval.
type Sample struct {
	Timestamp    time.Time
	CPUUtil      float64 // [0, 1] busy CPU fraction
	MemTotalGB   float64 // total visible RAM in GiB
	MemUsedGB    float64 // used RAM in GiB
	DiskReadMBs  float64 // disk read throughput in MB/s
	DiskWriteMBs float64 // disk write throughput in MB/s
	VCPUs        int     // number of vCPUs visible to the node
}

// Breakdown decomposes the estimated instantaneous power draw by subsystem.
type Breakdown struct {
	BaseWatts   float64 `json:"base_watts,omitempty"`
	CPUWatts    float64 `json:"cpu_watts,omitempty"`
	MemoryWatts float64 `json:"memory_watts,omitempty"`
	IOWatts     float64 `json:"io_watts,omitempty"`
}

// Reading is the point-in-time power and cumulative energy snapshot exposed by a worker node.
// EnergyKWh and EnergyJoules match the JSON contract expected by infracontroller's HTTPCounterMeter.
type Reading struct {
	Available    bool       `json:"available"`
	Method       SourceKind `json:"method"`
	Profile      string     `json:"profile,omitempty"`
	PowerWatts   float64    `json:"power_watts"`
	EnergyJoules float64    `json:"energy_joules"`
	EnergyKWh    float64    `json:"energy_kwh"`
	PUE          float64    `json:"pue"`
	CPUUtil      float64    `json:"cpu_util"`
	Breakdown    *Breakdown `json:"breakdown,omitempty"`
	SampledAt    time.Time  `json:"sampled_at"`
	StartedAt    time.Time  `json:"started_at"`
	Error        string     `json:"error,omitempty"`
}

// Estimator computes instantaneous IT power draw from an OS resource sample.
type Estimator interface {
	Kind() SourceKind
	ProfileName() string
	Estimate(sample Sample) (watts float64, breakdown *Breakdown, err error)
}

// Meter tracks instantaneous power and cumulative energy for the local worker node.
// Implementations must be safe for concurrent use.
type Meter interface {
	// Update feeds a new OS resource sample into the meter.
	// Hardware counter meters may treat this as a no-op or refresh their cache.
	Update(sample Sample)

	// Read returns the latest power and cumulative energy snapshot without blocking on heavy I/O.
	Read(ctx context.Context) Reading
}

// Config parameterizes the worker node power meter.
type Config struct {
	Method         SourceKind
	FallbackMethod SourceKind
	Profile        string // e.g. "gcp:n2", "gcp:n2-standard-4", or "custom"
	RAPLPath       string
	PUE            float64

	// Parameters for linear / nonlinear models.
	IdleWatts float64
	BusyWatts float64
	ExponentR float64

	// Parameters for CCF / SPECpower / resource models.
	BaseWatts        float64
	CPUWattsPerUtil  float64
	MemWattsPerGB    float64
	DiskWattsPerMBps float64
	VCPUs            int
}

// DefaultConfig selects CCF on N2. Explicit auto prefers RAPL and falls back to CCF.
func DefaultConfig() Config {
	return Config{
		Method:         SourceCCF,
		FallbackMethod: SourceCCF,
		Profile:        DefaultGCPProfile,
		RAPLPath:       DefaultRAPLDomainDir,
		PUE:            DefaultPUE,
		IdleWatts:      DefaultIdleWatts,
		BusyWatts:      DefaultBusyWatts,
		ExponentR:      DefaultExponentR,
		MemWattsPerGB:  DefaultMemWattsGB,
	}
}

var (
	defaultMu    sync.RWMutex
	defaultMeter Meter
)

// Default returns the process-wide worker power meter, or nil if not configured.
func Default() Meter {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultMeter
}

// SetDefault installs the process-wide worker power meter.
func SetDefault(m Meter) {
	defaultMu.Lock()
	defer defaultMu.Unlock()
	defaultMeter = m
}

// NewMeter builds a Meter according to cfg.
func NewMeter(cfg Config) (Meter, error) {
	if cfg.PUE <= 0 {
		cfg.PUE = DefaultPUE
	}
	if cfg.RAPLPath == "" {
		cfg.RAPLPath = DefaultRAPLDomainDir
	}

	method := SourceKind(strings.ToLower(strings.TrimSpace(string(cfg.Method))))
	if method == "" {
		method = SourceCCF
	}

	if method == SourceAuto {
		if IsRAPLAvailable(cfg.RAPLPath) {
			return NewRAPLMeter(cfg.RAPLPath, cfg.PUE), nil
		}
		fallback := SourceKind(strings.ToLower(strings.TrimSpace(string(cfg.FallbackMethod))))
		if fallback == "" || fallback == SourceAuto || fallback == SourceRAPL {
			fallback = SourceCCF
		}
		method = fallback
	}

	switch method {
	case SourceRAPL:
		return NewRAPLMeter(cfg.RAPLPath, cfg.PUE), nil
	case SourceCCF:
		est, err := NewCCFEstimator(cfg)
		if err != nil {
			return nil, err
		}
		return NewEstimatorMeter(est, cfg.PUE), nil
	case SourceSPECpower:
		est, err := NewSPECpowerEstimator(cfg)
		if err != nil {
			return nil, err
		}
		return NewEstimatorMeter(est, cfg.PUE), nil
	case SourceNonlinear:
		est, err := NewNonlinearEstimator(cfg.IdleWatts, cfg.BusyWatts, cfg.ExponentR)
		if err != nil {
			return nil, err
		}
		return NewEstimatorMeter(est, cfg.PUE), nil
	case SourceLinear:
		est, err := NewLinearEstimator(cfg.IdleWatts, cfg.BusyWatts)
		if err != nil {
			return nil, err
		}
		return NewEstimatorMeter(est, cfg.PUE), nil
	case SourceResource:
		est, err := NewResourceEstimator(cfg)
		if err != nil {
			return nil, err
		}
		return NewEstimatorMeter(est, cfg.PUE), nil
	default:
		return nil, fmt.Errorf("unsupported power method %q (expected ccf, auto, rapl, specpower, nonlinear, linear, or resource)", cfg.Method)
	}
}

// EstimatorMeter wraps a software Estimator and integrates instantaneous power into cumulative energy.
type EstimatorMeter struct {
	estimator Estimator
	pue       float64
	startedAt time.Time
	nowFunc   func() time.Time

	mu             sync.Mutex
	hasSample      bool
	lastAt         time.Time
	lastPowerW     float64
	lastCPUUtil    float64
	lastBreak      *Breakdown
	lastErr        string
	energyJoules   float64
	reportedJoules float64
}

// NewEstimatorMeter creates a concurrent-safe Meter backed by estimator and PUE multiplier.
func NewEstimatorMeter(estimator Estimator, pue float64) *EstimatorMeter {
	if pue <= 0 {
		pue = DefaultPUE
	}
	now := time.Now().UTC()
	return &EstimatorMeter{
		estimator: estimator,
		pue:       pue,
		startedAt: now,
		nowFunc:   func() time.Time { return time.Now().UTC() },
	}
}

// SetClock overrides the clock used by the meter (primarily for deterministic tests).
func (m *EstimatorMeter) SetClock(fn func() time.Time) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nowFunc = fn
}

// Update advances the cumulative energy integral and records the new instantaneous estimate.
func (m *EstimatorMeter) Update(sample Sample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ts := sample.Timestamp
	if ts.IsZero() {
		ts = m.nowFunc()
	}
	if sample.VCPUs <= 0 {
		sample.VCPUs = runtime.NumCPU()
	}

	if m.hasSample && ts.Before(m.lastAt) {
		return
	}
	watts, brk, err := m.estimator.Estimate(sample)

	if err != nil {
		m.lastErr = err.Error()
		return
	}

	totalWatts := watts * m.pue
	if m.hasSample && ts.After(m.lastAt) {
		dt := ts.Sub(m.lastAt).Seconds()
		// Trapezoidal integration between previous and current instantaneous power.
		m.energyJoules += 0.5 * (m.lastPowerW + totalWatts) * dt
	}

	m.hasSample = true
	m.lastAt = ts
	m.lastPowerW = totalWatts
	m.lastCPUUtil = clamp01(sample.CPUUtil)
	m.lastBreak = brk
	m.lastErr = ""
}

// Read returns the latest reading, advancing cumulative energy up to now using the last known power draw.
func (m *EstimatorMeter) Read(_ context.Context) Reading {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.nowFunc()

	if !m.hasSample {
		return Reading{
			Available: false,
			Method:    m.estimator.Kind(),
			Profile:   m.estimator.ProfileName(),
			PUE:       m.pue,
			StartedAt: m.startedAt,
			SampledAt: now,
			Error:     m.lastErr,
		}
	}

	energyJ := m.energyJoules
	if now.After(m.lastAt) {
		energyJ += m.lastPowerW * now.Sub(m.lastAt).Seconds()
	}

	// A later trapezoid can revise a prior extrapolation downward. Keep the
	// exported counter monotonic without changing the sampled integral.
	energyJ = math.Max(energyJ, m.reportedJoules)
	m.reportedJoules = energyJ

	var brkCopy *Breakdown
	if m.lastBreak != nil {
		cp := *m.lastBreak
		brkCopy = &cp
	}

	return Reading{
		Available:    true,
		Method:       m.estimator.Kind(),
		Profile:      m.estimator.ProfileName(),
		PowerWatts:   round4(m.lastPowerW),
		EnergyJoules: round4(energyJ),
		EnergyKWh:    energyJ / joulesPerKWh,
		PUE:          m.pue,
		CPUUtil:      round4(m.lastCPUUtil),
		Breakdown:    brkCopy,
		SampledAt:    m.lastAt,
		StartedAt:    m.startedAt,
		Error:        m.lastErr,
	}
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}
