package power

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultRAPLDomainDir is the standard Linux sysfs powercap path for package 0.
const DefaultRAPLDomainDir = "/sys/class/powercap/intel-rapl:0"

// IsRAPLAvailable reports whether the RAPL energy_uj file in domainDir exists and is readable.
func IsRAPLAvailable(domainDir string) bool {
	if domainDir == "" {
		domainDir = DefaultRAPLDomainDir
	}
	f, err := os.Open(filepath.Join(domainDir, "energy_uj"))
	if err != nil {
		return false
	}
	_ = f.Close()
	return true
}

// RAPLMeter reads cumulative package energy directly from Linux Intel RAPL sysfs files
// (energy_uj and optional max_energy_range_uj for 32-bit counter wrap-around handling).
//
// References:
//   - G. Fieni, R. Rouvoy, and L. Seinturier, "SmartWatts: Self-Calibrating Software-Defined
//     Power Meter for Containers", arXiv:2001.02505 (2020).
//     Uses Intel RAPL package/DRAM domains as the hardware ground-truth signal on bare-metal hosts.
//   - "Container-level Energy Observability in Kubernetes Clusters", arXiv:2504.10702 (2025).
//     Analyzes RAPL hardware counters vs. software attribution (Kepler/KubeWatt) at node level.
type RAPLMeter struct {
	energyPath   string
	maxRangePath string
	pue          float64
	startedAt    time.Time
	nowFunc      func() time.Time

	mu           sync.Mutex
	initialized  bool
	lastRawUJ    float64
	lastAt       time.Time
	lastPowerW   float64
	lastCPUUtil  float64
	energyJoules float64
	lastErr      string
}

// NewRAPLMeter creates a hardware-backed Meter for domainDir.
func NewRAPLMeter(domainDir string, pue float64) *RAPLMeter {
	if domainDir == "" {
		domainDir = DefaultRAPLDomainDir
	}
	if pue <= 0 {
		pue = DefaultPUE
	}
	now := time.Now().UTC()
	return &RAPLMeter{
		energyPath:   filepath.Join(domainDir, "energy_uj"),
		maxRangePath: filepath.Join(domainDir, "max_energy_range_uj"),
		pue:          pue,
		startedAt:    now,
		nowFunc:      func() time.Time { return time.Now().UTC() },
	}
}

// SetClock overrides the clock used by the meter (primarily for deterministic tests).
func (m *RAPLMeter) SetClock(fn func() time.Time) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nowFunc = fn
}

// Update refreshes the cached RAPL reading and stores the latest CPU utilization for reporting.
func (m *RAPLMeter) Update(sample Sample) {
	ts := sample.Timestamp
	if ts.IsZero() {
		ts = m.nowFunc()
	}
	m.mu.Lock()
	m.lastCPUUtil = clamp01(sample.CPUUtil)
	m.mu.Unlock()
	m.poll(ts)
}

// Read refreshes the RAPL counter and returns the current Reading.
func (m *RAPLMeter) Read(_ context.Context) Reading {
	now := m.nowFunc()
	m.poll(now)

	m.mu.Lock()
	defer m.mu.Unlock()

	return Reading{
		Available:    m.initialized && m.lastErr == "",
		Method:       SourceRAPL,
		Profile:      "hardware:intel-rapl",
		PowerWatts:   round4(m.lastPowerW),
		EnergyJoules: round4(m.energyJoules),
		EnergyKWh:    m.energyJoules / joulesPerKWh,
		PUE:          m.pue,
		CPUUtil:      round4(m.lastCPUUtil),
		SampledAt:    m.lastAt,
		StartedAt:    m.startedAt,
		Error:        m.lastErr,
	}
}

func (m *RAPLMeter) poll(now time.Time) {
	rawUJ, err := readSysfsFloat(m.energyPath)
	m.mu.Lock()
	defer m.mu.Unlock()

	if err != nil {
		m.lastErr = err.Error()
		m.lastAt = now
		return
	}

	if !m.initialized {
		m.initialized = true
		m.lastRawUJ = rawUJ
		m.lastAt = now
		m.lastErr = ""
		return
	}

	deltaUJ := rawUJ - m.lastRawUJ
	if deltaUJ < 0 {
		if maxRange, rangeErr := readSysfsFloat(m.maxRangePath); rangeErr == nil && maxRange > 0 {
			deltaUJ = (maxRange - m.lastRawUJ) + rawUJ
		} else {
			deltaUJ = rawUJ
		}
	}

	deltaJ := (deltaUJ / microJoulesPerJ) * m.pue
	m.energyJoules += deltaJ

	if dt := now.Sub(m.lastAt).Seconds(); dt > 0 {
		m.lastPowerW = deltaJ / dt
	}
	m.lastRawUJ = rawUJ
	m.lastAt = now
	m.lastErr = ""
}

func readSysfsFloat(path string) (float64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(string(data)), 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", path, err)
	}
	return v, nil
}
