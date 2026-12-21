package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
)

type prettyHandler struct {
	mu         *sync.Mutex
	w          io.Writer
	level      slog.Level
	color      bool
	palette    Palette
	timeFormat string
	component  string
	scope      string
	attrs      []slog.Attr
	groups     []string
}

// NewPrettyHandler creates a clean text slog.Handler writing to w using the shared palette.
func NewPrettyHandler(w io.Writer, level slog.Level, color bool, timeFormat string) slog.Handler {
	if timeFormat == "" {
		timeFormat = "15:04:05.000"
	}
	return newPrettyHandler(w, level, color, timeFormat)
}

func newPrettyHandler(w io.Writer, level slog.Level, color bool, timeFormat string) *prettyHandler {
	return &prettyHandler{
		mu:         &sync.Mutex{},
		w:          w,
		level:      level,
		color:      color,
		palette:    DefaultPalette,
		timeFormat: timeFormat,
	}
}

func (h *prettyHandler) Enabled(_ context.Context, lvl slog.Level) bool {
	return lvl >= h.level
}

func (h *prettyHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.Grow(128)

	ts := r.Time
	if ts.IsZero() {
		ts = time.Now()
	}
	h.palette.writeStyled(&b, h.palette.Timestamp, ts.Format(h.timeFormat), h.color)
	b.WriteByte(' ')

	h.palette.writeLevel(&b, r.Level, h.color)
	b.WriteByte(' ')

	comp := h.component
	scope := h.scope
	if comp == "" || scope == "" {
		r.Attrs(func(a slog.Attr) bool {
			if comp == "" && a.Key == "component" {
				comp = a.Value.Resolve().String()
			} else if scope == "" && (a.Key == "scope" || a.Key == "ring") {
				scope = a.Value.Resolve().String()
			}
			return comp == "" || scope == ""
		})
	}
	if comp != "" {
		h.palette.writeBadge(&b, comp, h.color, true)
		if scope != "" {
			h.palette.writeBadge(&b, scope, h.color, false)
		}
		b.WriteByte(' ')
	} else if scope != "" {
		h.palette.writeBadge(&b, scope, h.color, false)
		b.WriteByte(' ')
	}

	b.WriteString(r.Message)

	for _, a := range h.attrs {
		h.writeAttr(&b, "", a)
	}

	prefix := strings.Join(h.groups, ".")
	r.Attrs(func(a slog.Attr) bool {
		if prefix == "" {
			if a.Key == "component" && h.component == "" {
				return true
			}
			if (a.Key == "scope" || a.Key == "ring") && h.scope == "" {
				return true
			}
		}
		h.writeAttr(&b, prefix, a)
		return true
	})

	b.WriteByte('\n')

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.w, b.String())
	return err
}

func (h *prettyHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := *h
	clone.attrs = make([]slog.Attr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(clone.attrs, h.attrs)
	prefix := strings.Join(h.groups, ".")
	for _, a := range attrs {
		if prefix == "" && a.Key == "component" {
			clone.component = a.Value.Resolve().String()
			continue
		}
		if prefix == "" && (a.Key == "scope" || a.Key == "ring") {
			clone.scope = a.Value.Resolve().String()
			continue
		}
		if prefix != "" && a.Key != "" {
			a.Key = prefix + "." + a.Key
		}
		clone.attrs = append(clone.attrs, a)
	}
	return &clone
}

func (h *prettyHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	clone := *h
	clone.groups = make([]string, len(h.groups)+1)
	copy(clone.groups, h.groups)
	clone.groups[len(h.groups)] = name
	return &clone
}

func (h *prettyHandler) writeAttr(b *strings.Builder, prefix string, a slog.Attr) {
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return
	}

	key := a.Key
	if prefix != "" {
		if key != "" {
			key = prefix + "." + key
		} else {
			key = prefix
		}
	}

	if a.Value.Kind() == slog.KindGroup {
		for _, sub := range a.Value.Group() {
			h.writeAttr(b, key, sub)
		}
		return
	}

	b.WriteByte(' ')
	h.palette.writeStyled(b, h.palette.Key, key+"=", h.color)

	valStr := formatValue(a.Value)
	isErrKey := key == "err" || key == "error" || strings.HasSuffix(key, ".err") || strings.HasSuffix(key, ".error")
	if isErrKey {
		h.palette.writeStyled(b, h.palette.ErrValue, valStr, h.color)
	} else {
		b.WriteString(valStr)
	}
}

func formatValue(v slog.Value) string {
	switch v.Kind() {
	case slog.KindString:
		return formatString(v.String())
	case slog.KindInt64:
		return strconv.FormatInt(v.Int64(), 10)
	case slog.KindUint64:
		return strconv.FormatUint(v.Uint64(), 10)
	case slog.KindFloat64:
		return strconv.FormatFloat(v.Float64(), 'f', -1, 64)
	case slog.KindBool:
		return strconv.FormatBool(v.Bool())
	case slog.KindDuration:
		return v.Duration().Round(time.Microsecond).String()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339)
	default:
		return formatString(fmt.Sprint(v.Any()))
	}
}

func formatString(s string) string {
	if s == "" {
		return `""`
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c == '"' || c == '=' || c == 0x7f {
			return strconv.Quote(s)
		}
	}
	return s
}
