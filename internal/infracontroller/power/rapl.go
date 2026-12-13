package power

import "path/filepath"

const (
	// DefaultRAPLDomainDir is the standard Linux sysfs powercap path for package 0.
	DefaultRAPLDomainDir = "/sys/class/powercap/intel-rapl:0"
	microJoulesPerKWh    = 3.6e12
)

// NewRAPLMeter builds a FileCounterMeter configured for Linux powercap RAPL sysfs files
// (energy_uj and optional max_energy_range_uj for wrap-around handling).
func NewRAPLMeter(domainDir string) *FileCounterMeter {
	if domainDir == "" {
		domainDir = DefaultRAPLDomainDir
	}
	m := NewFileCounterMeter(filepath.Join(domainDir, "energy_uj"), 1.0/microJoulesPerKWh)
	m.MaxRangePath = filepath.Join(domainDir, "max_energy_range_uj")
	return m
}

// RAPLFactory returns a Factory creating RAPL meters for domainDir.
func RAPLFactory(domainDir string) Factory {
	return func() Meter {
		return NewRAPLMeter(domainDir)
	}
}
