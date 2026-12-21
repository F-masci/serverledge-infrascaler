package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// Init builds and installs the default slog.Logger according to cfg.
// It returns the configured logger and a close function that flushes/closes any open log file.
func Init(cfg Config) (*slog.Logger, func() error, error) {
	level, err := ParseLevel(cfg.Level)
	if err != nil {
		return nil, nil, err
	}

	format, err := normalizeFormat(cfg.Format)
	if err != nil {
		return nil, nil, err
	}

	colorMode, err := normalizeColorMode(cfg.Color)
	if err != nil {
		return nil, nil, err
	}

	var handlers []slog.Handler
	var closers []io.Closer

	if cfg.Console {
		out := cfg.ConsoleOut
		if out == nil {
			out = os.Stderr
		}
		useColor := shouldUseColor(colorMode, out)
		handlers = append(handlers, buildHandler(out, level, format, useColor, false))
	}

	if filePath := strings.TrimSpace(cfg.File); filePath != "" {
		if dir := filepath.Dir(filePath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, nil, fmt.Errorf("create log directory %q: %w", dir, err)
			}
		}
		f, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, nil, fmt.Errorf("open log file %q: %w", filePath, err)
		}
		closers = append(closers, f)
		// File output never contains ANSI escape codes and uses full ISO timestamps.
		handlers = append(handlers, buildHandler(f, level, format, false, true))
	}

	if cfg.ExtraHandler != nil {
		handlers = append(handlers, cfg.ExtraHandler)
	}

	var rootHandler slog.Handler
	switch len(handlers) {
	case 0:
		rootHandler = slog.DiscardHandler
	case 1:
		rootHandler = handlers[0]
	default:
		rootHandler = &multiHandler{handlers: handlers}
	}

	logger := slog.New(rootHandler)
	if comp := strings.TrimSpace(cfg.Component); comp != "" {
		logger = logger.With("component", comp)
	}

	slog.SetDefault(logger)

	closeFn := func() error {
		var firstErr error
		for _, c := range closers {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}

	return logger, closeFn, nil
}

// L returns the current default structured logger.
func L() *slog.Logger {
	return slog.Default()
}

func buildHandler(w io.Writer, level slog.Level, format string, color bool, fullTimestamp bool) slog.Handler {
	if format == "json" {
		return slog.NewJSONHandler(w, &slog.HandlerOptions{
			Level: level,
		})
	}
	timeFormat := "15:04:05.000"
	if fullTimestamp {
		timeFormat = "2006-01-02T15:04:05.000Z07:00"
	}
	return newPrettyHandler(w, level, color, timeFormat)
}
