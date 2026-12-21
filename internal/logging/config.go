package logging

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// Config controls the centralized logger setup shared by all ServerlEdge components.
type Config struct {
	// Level sets the minimum log level: debug, info, warn, error (default: info).
	Level string
	// Format sets the log encoding: text or json (default: text).
	Format string
	// File is an optional path to a log file. Empty disables file logging.
	File string
	// Console enables writing logs to the terminal (stderr). Default: true.
	Console bool
	// Color controls ANSI coloring on console output: auto, always, never (default: auto).
	Color string
	// Component identifies the emitting binary/service (e.g. "ic", "lb", "serverledge").
	Component string

	// ConsoleOut overrides the terminal writer (defaults to os.Stderr). Intended for tests.
	ConsoleOut io.Writer
	// ExtraHandler optionally attaches an additional slog.Handler (e.g. a TUI log ring buffer).
	ExtraHandler slog.Handler
}

// DefaultConfig returns the standard defaults: info level, clean text output on console only, auto colors.
func DefaultConfig(component string) Config {
	return Config{
		Level:     "info",
		Format:    "text",
		File:      "",
		Console:   true,
		Color:     "auto",
		Component: component,
	}
}

// RegisterFlags binds the standard logging flags to fs so every CLI binary exposes the same interface.
func RegisterFlags(fs *flag.FlagSet, cfg *Config) {
	fs.StringVar(&cfg.Level, "log-level", cfg.Level, "minimum log level: debug | info | warn | error")
	fs.StringVar(&cfg.Format, "log-format", cfg.Format, "log format: text | json")
	fs.StringVar(&cfg.File, "log-file", cfg.File, "optional path to append logs to (empty disables file output)")
	fs.BoolVar(&cfg.Console, "log-console", cfg.Console, "write logs to terminal (set -log-console=false to disable)")
	fs.StringVar(&cfg.Color, "log-color", cfg.Color, "console ANSI color mode: auto | always | never")
}

// ParseLevel converts a level name into slog.Level.
func ParseLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug", "dbg":
		return slog.LevelDebug, nil
	case "warn", "warning", "wrn":
		return slog.LevelWarn, nil
	case "error", "err":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unsupported log level %q (supported: debug, info, warn, error)", raw)
	}
}

func normalizeFormat(raw string) (string, error) {
	format := strings.ToLower(strings.TrimSpace(raw))
	if format == "" {
		return "text", nil
	}
	if format != "text" && format != "json" {
		return "", fmt.Errorf("unsupported log format %q (supported: text, json)", raw)
	}
	return format, nil
}

func normalizeColorMode(raw string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	if mode == "" {
		return "auto", nil
	}
	if mode != "auto" && mode != "always" && mode != "never" {
		return "", fmt.Errorf("unsupported log color mode %q (supported: auto, always, never)", raw)
	}
	return mode, nil
}

// ShouldUseColor reports whether ANSI colors should be enabled for w given mode ("auto", "always", "never").
func ShouldUseColor(mode string, w io.Writer) bool {
	return shouldUseColor(mode, w)
}

func shouldUseColor(mode string, w io.Writer) bool {
	switch mode {
	case "always":
		return true
	case "never":
		return false
	default: // "auto"
		if _, noColor := os.LookupEnv("NO_COLOR"); noColor {
			return false
		}
		if strings.EqualFold(os.Getenv("TERM"), "dumb") {
			return false
		}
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
}
