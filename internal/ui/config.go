package ui

import (
	"flag"
	"io"
	"os"
	"time"
)

const (
	defaultRefreshInterval = 500 * time.Millisecond
	defaultLogLines        = 200
)

// Config controls the optional Rich-Live-style terminal dashboard shared by all components.
type Config struct {
	// Enabled turns on the live TUI (disabled by default).
	Enabled bool
	// RefreshInterval controls how frequently the live dashboard redraws.
	RefreshInterval time.Duration
	// LogLines is the number of recent log lines shown in the bottom panel (default: 10).
	LogLines int
}

// DefaultConfig returns the default UI configuration (disabled by default).
func DefaultConfig() Config {
	return Config{
		Enabled:         false,
		RefreshInterval: defaultRefreshInterval,
		LogLines:        defaultLogLines,
	}
}

// RegisterFlags binds the standard TUI flags to fs so every binary exposes the same options.
func RegisterFlags(fs *flag.FlagSet, cfg *Config) {
	fs.BoolVar(&cfg.Enabled, "tui", cfg.Enabled, "enable live terminal dashboard (disables raw console logs)")
	fs.DurationVar(&cfg.RefreshInterval, "tui-refresh", cfg.RefreshInterval, "live dashboard refresh interval")
}

// IsTTY reports whether w is backed by an interactive terminal character device.
func IsTTY(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
