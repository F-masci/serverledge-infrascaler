package ui

import (
	"log/slog"
	"strings"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/logging"
)

// LogBuffer is a thread-safe ring buffer of the most recent formatted log lines.
// It plugs directly into internal/logging via ExtraHandler so the TUI renders
// the exact same log lines as the classic logger.
type LogBuffer struct {
	mu       sync.Mutex
	capacity int
	lines    []string
	pending  string
	onWrite  func()
}

// NewLogBuffer creates a LogBuffer retaining at most capacity lines (defaults to 10).
func NewLogBuffer(capacity int) *LogBuffer {
	if capacity <= 0 {
		capacity = defaultLogLines
	}
	return &LogBuffer{
		capacity: capacity,
		lines:    make([]string, 0, capacity),
	}
}

// SetOnWrite registers an optional callback invoked whenever a new log line is appended.
func (b *LogBuffer) SetOnWrite(fn func()) {
	b.mu.Lock()
	b.onWrite = fn
	b.mu.Unlock()
}

// Handler returns a slog.Handler that formats records into this ring buffer.
func (b *LogBuffer) Handler(level slog.Level, color bool) slog.Handler {
	return logging.NewPrettyHandler(b, level, color, "15:04:05.000")
}

// Write implements io.Writer so prettyHandler can stream formatted lines directly into the ring buffer.
func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.pending += string(p)
	appended := false
	for {
		idx := strings.IndexByte(b.pending, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimRight(b.pending[:idx], "\r")
		b.pending = b.pending[idx+1:]
		if len(b.lines) >= b.capacity {
			copy(b.lines, b.lines[1:])
			b.lines[len(b.lines)-1] = line
		} else {
			b.lines = append(b.lines, line)
		}
		appended = true
	}
	cb := b.onWrite
	b.mu.Unlock()

	if appended && cb != nil {
		cb()
	}
	return len(p), nil
}

// Lines returns a snapshot copy of the buffered log lines in chronological order.
func (b *LogBuffer) Lines() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.lines))
	copy(out, b.lines)
	return out
}

// Capacity returns the maximum number of lines retained by this buffer.
func (b *LogBuffer) Capacity() int {
	return b.capacity
}
