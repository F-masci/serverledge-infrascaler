package power

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FileCounterMeter reads a cumulative hardware/kernel energy counter from the filesystem
// (e.g. Linux powercap RAPL, hwmon, or custom sysfs/procfs files).
//
// Specialized filesystem meters (such as RAPLMeter) reuse this type by configuring
// Path, MaxRangePath, ScaleToKWh, and optionally BuildPath or ParseRaw.
type FileCounterMeter struct {
	Path         string
	MaxRangePath string
	ScaleToKWh   float64 // converts raw counter units to kWh (defaults to Joules -> kWh)
	BuildPath    func(sample NodeSample) (string, error)
	ParseRaw     func(raw []byte) (float64, error)

	mu          sync.Mutex
	initialized bool
	lastRaw     float64
	maxRange    float64
}

// NewFileCounterMeter builds a FileCounterMeter reading from path and scaling raw values by scaleToKWh.
// If scaleToKWh <= 0, raw values are assumed to be in Joules (1 / 3_600_000).
func NewFileCounterMeter(path string, scaleToKWh float64) *FileCounterMeter {
	if scaleToKWh <= 0 {
		scaleToKWh = 1.0 / joulesPerKWh
	}
	return &FileCounterMeter{
		Path:       path,
		ScaleToKWh: scaleToKWh,
	}
}

// FileCounterFactory returns a Factory creating independent FileCounterMeter instances per node.
func FileCounterFactory(path string, scaleToKWh float64) Factory {
	return func() Meter {
		return NewFileCounterMeter(path, scaleToKWh)
	}
}

// Advance is a no-op because filesystem hardware counters integrate continuously.
func (m *FileCounterMeter) Advance(_ time.Time, _ NodeSample) {}

// IntervalEnergyKWh reads the counter file and returns the kWh consumed since the previous baseline.
// The first read establishes the baseline and returns 0.
func (m *FileCounterMeter) IntervalEnergyKWh(_ context.Context, _ time.Time, sample NodeSample, reset bool) (float64, error) {
	path, err := m.resolvePath(sample)
	if err != nil {
		return 0, err
	}
	currentRaw, err := m.readValue(path)
	if err != nil {
		return 0, fmt.Errorf("read energy file %s: %w", path, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.initialized {
		if m.MaxRangePath != "" {
			if maxVal, err := m.readValue(m.MaxRangePath); err == nil {
				m.maxRange = maxVal
			}
		}
		m.lastRaw = currentRaw
		m.initialized = true
		return 0, nil
	}

	var deltaRaw float64
	switch {
	case currentRaw >= m.lastRaw:
		deltaRaw = currentRaw - m.lastRaw
	case m.maxRange > m.lastRaw:
		// Counter wrapped around MaxRangePath.
		deltaRaw = (m.maxRange - m.lastRaw) + currentRaw
	default:
		// Counter reset (e.g. host reboot) without known range.
		deltaRaw = currentRaw
	}

	if reset {
		m.lastRaw = currentRaw
	}
	scale := m.ScaleToKWh
	if scale <= 0 {
		scale = 1.0 / joulesPerKWh
	}
	return deltaRaw * scale, nil
}

func (m *FileCounterMeter) resolvePath(sample NodeSample) (string, error) {
	if m.BuildPath != nil {
		return m.BuildPath(sample)
	}
	if m.Path == "" {
		return "", fmt.Errorf("energy counter file path is required")
	}
	return m.Path, nil
}

func (m *FileCounterMeter) readValue(path string) (float64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if m.ParseRaw != nil {
		return m.ParseRaw(raw)
	}
	return strconv.ParseFloat(strings.TrimSpace(string(raw)), 64)
}
