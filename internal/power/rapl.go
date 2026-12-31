package power

import (
	"context"
	"fmt"
	"math"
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
	_, err := readSysfsFloat(filepath.Join(domainDir, "energy_uj"))
	return err == nil
}

// RAPLMeter reads the selected Linux powercap domain (default: package 0).
// Source: https://docs.kernel.org/power/powercap/powercap.html
// Related work: Fieni, Rouvoy & Seinturier, "SmartWatts: Self-Calibrating
// Software-Defined Power Meter for Containers", https://arxiv.org/abs/2001.02505,
// and "Container-level Energy Observability in Kubernetes Clusters",
// https://arxiv.org/abs/2504.10702.
//
// The first energy_uj reading sets the baseline. Subsequent deltas divided by
// 1e6 give joules before PUE. Divide by elapsed seconds for mean power.
// max_energy_range_uj allows one wrap per interval. No fitted coefficients or
// container attribution are used. Check the domain name and sampling period
// before comparing readings. A package counter excludes other sockets and
// does not represent whole-machine AC power or an individual guest VM.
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
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastCPUUtil = clamp01(sample.CPUUtil)
	m.poll(sample.Timestamp)
}

// Read refreshes the RAPL counter and returns the current Reading.
func (m *RAPLMeter) Read(_ context.Context) Reading {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poll(time.Time{})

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
	// Caller holds m.mu across the read and delta calculation.
	if now.IsZero() {
		now = m.nowFunc()
	}
	if m.initialized && now.Before(m.lastAt) {
		return
	}
	rawUJ, err := readSysfsFloat(m.energyPath)

	if err != nil {
		m.lastErr = err.Error()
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
	if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid counter %s", path)
	}
	return v, nil
}
