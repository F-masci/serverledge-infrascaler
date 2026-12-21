package logging

import (
	"log/slog"
	"strings"
)

// ANSI escape sequences for the subtle console palette.
const (
	ansiReset   = "\033[0m"
	ansiDim     = "\033[2m"
	ansiBold    = "\033[1m"
	ansiRed     = "\033[31m"
	ansiBoldRed = "\033[1;31m"
	ansiYellow  = "\033[33m"
	ansiCyan    = "\033[36m"
)

// Palette defines the ANSI styles used by the console text handler.
type Palette struct {
	Timestamp string
	Debug     string
	Info      string
	Warn      string
	Error     string
	Bracket   string
	Component string
	Key       string
	ErrValue  string
}

// DefaultPalette provides a clean, low-noise terminal color scheme.
var DefaultPalette = Palette{
	Timestamp: ansiDim,
	Debug:     ansiDim,
	Info:      ansiCyan,
	Warn:      ansiYellow,
	Error:     ansiBoldRed,
	Bracket:   ansiDim,
	Component: ansiBold,
	Key:       ansiDim,
	ErrValue:  ansiRed,
}

func (p Palette) writeStyled(b *strings.Builder, style, text string, color bool) {
	if color && style != "" {
		b.WriteString(style)
		b.WriteString(text)
		b.WriteString(ansiReset)
		return
	}
	b.WriteString(text)
}

func (p Palette) writeLevel(b *strings.Builder, lvl slog.Level, color bool) {
	var label, style string
	switch {
	case lvl >= slog.LevelError:
		label = "ERR"
		style = p.Error
	case lvl >= slog.LevelWarn:
		label = "WRN"
		style = p.Warn
	case lvl >= slog.LevelInfo:
		label = "INF"
		style = p.Info
	default:
		label = "DBG"
		style = p.Debug
	}
	p.writeStyled(b, style, label, color)
}

func (p Palette) writeBadge(b *strings.Builder, text string, color bool, bold bool) {
	p.writeStyled(b, p.Bracket, "[", color)
	if bold {
		p.writeStyled(b, p.Component, text, color)
	} else {
		b.WriteString(text)
	}
	p.writeStyled(b, p.Bracket, "]", color)
}
