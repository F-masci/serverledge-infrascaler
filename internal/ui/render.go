package ui

import (
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"unicode/utf8"
	"unsafe"
)

const (
	uiReset  = "\033[0m"
	uiDim    = "\033[2m"
	uiBold   = "\033[1m"
	uiCyan   = "\033[1;36m"
	uiGreen  = "\033[32m"
	uiYellow = "\033[33m"
	uiRed    = "\033[1;31m"
)

// KV represents a single key-value entry in a dashboard panel.
type KV struct {
	Key   string
	Value string
}

// Section represents a titled panel of key-value metrics or custom preformatted lines.
type Section struct {
	Title string
	Items []KV
	Lines []string
}

type winsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

func terminalSize(w io.Writer) (int, int) {
	width, height := 100, 30
	if f, ok := w.(*os.File); ok {
		ws := &winsize{}
		_, _, errno := syscall.Syscall(
			syscall.SYS_IOCTL,
			f.Fd(),
			uintptr(syscall.TIOCGWINSZ),
			uintptr(unsafe.Pointer(ws)),
		)
		if errno == 0 {
			if ws.Col >= 40 {
				width = int(ws.Col)
			}
			if ws.Row >= 12 {
				height = int(ws.Row)
			}
			return width, height
		}
	}
	if cols, err := strconv.Atoi(os.Getenv("COLUMNS")); err == nil && cols >= 40 {
		width = cols
	}
	if rows, err := strconv.Atoi(os.Getenv("LINES")); err == nil && rows >= 12 {
		height = rows
	}
	return width, height
}

// visibleLen returns the number of visible runes in s, ignoring ANSI CSI escape sequences.
func visibleLen(s string) int {
	n := 0
	inEsc := false
	for i := 0; i < len(s); {
		if !inEsc && s[i] == '\033' && i+1 < len(s) && s[i+1] == '[' {
			inEsc = true
			i += 2
			continue
		}
		if inEsc {
			c := s[i]
			i++
			if c >= '@' && c <= '~' {
				inEsc = false
			}
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		n++
		i += size
	}
	return n
}

// truncateANSI truncates s to at most maxWidth visible runes while preserving ANSI sequences
// and resetting style if truncation occurs.
func truncateANSI(s string, maxWidth int) string {
	if maxWidth <= 0 {
		return ""
	}
	if visibleLen(s) <= maxWidth {
		return s
	}
	target := maxWidth - 1
	if target < 0 {
		target = 0
	}

	var b strings.Builder
	b.Grow(len(s))
	vis := 0
	inEsc := false
	hasANSI := false

	for i := 0; i < len(s); {
		if !inEsc && s[i] == '\033' && i+1 < len(s) && s[i+1] == '[' {
			inEsc = true
			hasANSI = true
			b.WriteString("\033[")
			i += 2
			continue
		}
		if inEsc {
			c := s[i]
			b.WriteByte(c)
			i++
			if c >= '@' && c <= '~' {
				inEsc = false
			}
			continue
		}
		if vis >= target {
			break
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		b.WriteRune(r)
		vis++
		i += size
	}

	if hasANSI {
		b.WriteString(uiReset)
	}
	b.WriteRune('…')
	return b.String()
}

func renderPanel(b *strings.Builder, title, rightMeta string, lines []string, width int, color bool) {
	if width < 40 {
		width = 40
	}
	inner := width - 2 // left + right border
	contentWidth := inner - 2

	// Top border: ╭─ Title ─── rightMeta ─╮
	borderStyle := ""
	titleStyle := ""
	metaStyle := ""
	reset := ""
	if color {
		borderStyle = uiDim
		titleStyle = uiCyan
		metaStyle = uiDim
		reset = uiReset
	}

	titleText := " " + truncateANSI(title, inner-5) + " "
	metaText := ""
	if rightMeta != "" {
		metaText = " " + rightMeta + " "
	}

	titleVis := visibleLen(titleText)
	metaVis := visibleLen(metaText)
	dashes := inner - 1 - titleVis - metaVis - 1
	if dashes < 1 {
		metaText = ""
		metaVis = 0
		dashes = inner - 1 - titleVis - 1
		if dashes < 1 {
			dashes = 1
		}
	}

	b.WriteString(borderStyle)
	b.WriteString("╭─")
	b.WriteString(reset)
	b.WriteString(titleStyle)
	b.WriteString(titleText)
	b.WriteString(reset)
	b.WriteString(borderStyle)
	b.WriteString(strings.Repeat("─", dashes))
	b.WriteString(reset)
	if metaText != "" {
		b.WriteString(metaStyle)
		b.WriteString(metaText)
		b.WriteString(reset)
	}
	b.WriteString(borderStyle)
	b.WriteString("─╮")
	b.WriteString(reset)
	b.WriteByte('\n')

	// Body lines
	for _, raw := range lines {
		clipped := truncateANSI(raw, contentWidth)
		pad := contentWidth - visibleLen(clipped)
		if pad < 0 {
			pad = 0
		}
		b.WriteString(borderStyle)
		b.WriteString("│")
		b.WriteString(reset)
		b.WriteByte(' ')
		b.WriteString(clipped)
		if pad > 0 {
			b.WriteString(strings.Repeat(" ", pad))
		}
		b.WriteByte(' ')
		b.WriteString(borderStyle)
		b.WriteString("│")
		b.WriteString(reset)
		b.WriteByte('\n')
	}

	// Bottom border
	b.WriteString(borderStyle)
	b.WriteString("╰")
	b.WriteString(strings.Repeat("─", inner))
	b.WriteString("╯")
	b.WriteString(reset)
	b.WriteByte('\n')
}

// renderKVGrid formats key-value items in a clean 2-column grid (or 1-column on narrow terminals).
func renderKVGrid(items []KV, contentWidth int, color bool) []string {
	if len(items) == 0 {
		return nil
	}

	keyStyle := ""
	reset := ""
	if color {
		keyStyle = uiDim
		reset = uiReset
	}

	// Single-column fallback for narrow terminals.
	if contentWidth < 68 || len(items) == 1 {
		maxKey := 0
		for _, it := range items {
			if l := visibleLen(it.Key); l > maxKey {
				maxKey = l
			}
		}
		lines := make([]string, 0, len(items))
		for _, it := range items {
			pad := maxKey - visibleLen(it.Key)
			lines = append(lines, keyStyle+it.Key+strings.Repeat(" ", pad)+reset+"  "+it.Value)
		}
		return lines
	}

	// 2-column layout
	gap := 3
	colWidth := (contentWidth - gap) / 2
	rows := (len(items) + 1) / 2

	leftMaxKey, rightMaxKey := 0, 0
	for i, it := range items {
		l := visibleLen(it.Key)
		if i%2 == 0 {
			if l > leftMaxKey {
				leftMaxKey = l
			}
		} else if l > rightMaxKey {
			rightMaxKey = l
		}
	}

	lines := make([]string, 0, rows)
	for r := 0; r < rows; r++ {
		li := r * 2
		ri := li + 1

		left := items[li]
		leftKeyPad := leftMaxKey - visibleLen(left.Key)
		leftStr := keyStyle + left.Key + strings.Repeat(" ", leftKeyPad) + reset + "  " + left.Value
		leftStr = truncateANSI(leftStr, colWidth)
		leftFill := colWidth - visibleLen(leftStr)
		if leftFill < 0 {
			leftFill = 0
		}

		if ri < len(items) {
			right := items[ri]
			rightKeyPad := rightMaxKey - visibleLen(right.Key)
			rightStr := keyStyle + right.Key + strings.Repeat(" ", rightKeyPad) + reset + "  " + right.Value
			rightStr = truncateANSI(rightStr, colWidth)
			lines = append(lines, leftStr+strings.Repeat(" ", leftFill+gap)+rightStr)
		} else {
			lines = append(lines, leftStr)
		}
	}
	return lines
}
