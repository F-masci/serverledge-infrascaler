package ui

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// DashboardOptions configures a reusable Rich-Live-style terminal dashboard for any component.
type DashboardOptions struct {
	Title           string
	StaticConfig    []KV
	MetricsProvider func() []Section
	// Layout receives the panel content width and total rows available for metrics.
	Layout          func(width, rows int) []Section
	Logs            *LogBuffer
	RefreshInterval time.Duration
	Color           bool
	Out             io.Writer
}

// Dashboard renders an in-place live terminal view composed of:
//  1. Static component configuration panel
//  2. Component-specific dynamic metrics section(s)
//  3. Shared bottom panel displaying the last N real log lines
type Dashboard struct {
	opts      DashboardOptions
	out       io.Writer
	startedAt time.Time

	mu       sync.Mutex
	status   string
	running  bool
	cancel   context.CancelFunc
	doneCh   chan struct{}
	notifyCh chan struct{}
}

// NewDashboard constructs a live Dashboard ready to be started.
func NewDashboard(opts DashboardOptions) *Dashboard {
	out := opts.Out
	if out == nil {
		out = os.Stderr
	}
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = defaultRefreshInterval
	}
	return &Dashboard{
		opts:      opts,
		out:       out,
		startedAt: time.Now(),
		status:    "running",
		notifyCh:  make(chan struct{}, 1),
	}
}

// SetStatus updates the header status badge (e.g. "starting", "running", "stopping", "stopped").
func (d *Dashboard) SetStatus(status string) {
	d.mu.Lock()
	d.status = status
	d.mu.Unlock()
	d.triggerRefresh()
}

func (d *Dashboard) triggerRefresh() {
	select {
	case d.notifyCh <- struct{}{}:
	default:
	}
}

// Start hides the terminal cursor and launches the background in-place refresh loop.
func (d *Dashboard) Start(ctx context.Context) {
	d.mu.Lock()
	if d.running {
		d.mu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.doneCh = make(chan struct{})
	d.running = true
	d.mu.Unlock()

	if d.opts.Logs != nil {
		d.opts.Logs.SetOnWrite(d.triggerRefresh)
	}

	// Enter alternate screen and hide cursor while full-height live view is active.
	_, _ = io.WriteString(d.out, "\033[?1049h\033[?25l")
	d.draw()

	go func() {
		defer close(d.doneCh)
		ticker := time.NewTicker(d.opts.RefreshInterval)
		defer ticker.Stop()

		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				d.draw()
			case <-d.notifyCh:
				d.draw()
			}
		}
	}()
}

// Stop halts the refresh loop, draws one final frame, and restores the terminal cursor.
func (d *Dashboard) Stop() {
	d.mu.Lock()
	if !d.running {
		d.mu.Unlock()
		return
	}
	cancel := d.cancel
	done := d.doneCh
	d.running = false
	d.mu.Unlock()

	if d.opts.Logs != nil {
		d.opts.Logs.SetOnWrite(nil)
	}

	cancel()
	<-done

	d.SetStatus("stopped")
	d.draw()
	// Restore cursor and exit alternate screen.
	_, _ = io.WriteString(d.out, "\033[?25h\033[?1049l")
}

// RenderFrame produces the complete formatted frame sized to width x height,
// expanding the bottom Logs panel to fill all remaining vertical space.
func (d *Dashboard) RenderFrame(width, height int) string {
	d.mu.Lock()
	status := d.status
	d.mu.Unlock()

	if width < 40 {
		width = 40
	}
	if height < 12 {
		height = 12
	}
	contentWidth := width - 4

	var b strings.Builder
	b.Grow(2048)

	uptime := formatDuration(time.Since(d.startedAt))
	meta := fmt.Sprintf("%s · uptime %s", status, uptime)
	title := d.opts.Title
	if title == "" {
		title = "ServerlEdge"
	}

	// 1. Static configuration panel
	cfgLines := renderKVGrid(d.opts.StaticConfig, contentWidth, d.opts.Color)
	if len(cfgLines) == 0 {
		cfgLines = []string{"—"}
	}
	if d.opts.Layout != nil && height < 27 {
		cfgLines = cfgLines[:1]
	}
	renderPanel(&b, title, meta, cfgLines, width, d.opts.Color)

	// 2. Component-specific dynamic metrics panels
	var sections []Section
	if d.opts.Layout != nil {
		rows := height - len(cfgLines) - 2
		if d.opts.Logs != nil {
			rows -= 3
		}
		sections = d.opts.Layout(contentWidth, rows)
	} else if d.opts.MetricsProvider != nil {
		sections = d.opts.MetricsProvider()
	}
	for _, sec := range sections {
		var lines []string
		if len(sec.Items) > 0 {
			lines = append(lines, renderKVGrid(sec.Items, contentWidth, d.opts.Color)...)
		}
		lines = append(lines, sec.Lines...)
		if len(lines) == 0 {
			lines = []string{"—"}
		}
		renderPanel(&b, sec.Title, "", lines, width, d.opts.Color)
	}

	// 3. Shared bottom panel: fills all remaining vertical space with the latest real log lines.
	if d.opts.Logs != nil {
		usedRows := strings.Count(b.String(), "\n")
		// Leave 2 rows for the Logs panel top/bottom borders.
		availRows := height - usedRows - 2
		if d.opts.Layout != nil {
			availRows = max(1, availRows)
		} else if availRows < 3 {
			availRows = 3
		}

		allLines := d.opts.Logs.Lines()
		var displayLines []string
		if len(allLines) == 0 {
			if d.opts.Color {
				displayLines = append(displayLines, uiDim+"(no log events yet)"+uiReset)
			} else {
				displayLines = append(displayLines, "(no log events yet)")
			}
		} else {
			if len(allLines) > availRows {
				allLines = allLines[len(allLines)-availRows:]
			}
			displayLines = append(displayLines, allLines...)
		}
		for len(displayLines) < availRows {
			displayLines = append(displayLines, "")
		}

		renderPanel(&b, "Logs", "", displayLines, width, d.opts.Color)
	}

	return strings.TrimSuffix(b.String(), "\n")
}

func (d *Dashboard) draw() {
	width, height := terminalSize(d.out)
	frame := d.RenderFrame(width, height)

	d.mu.Lock()
	defer d.mu.Unlock()

	var out strings.Builder
	out.Grow(len(frame) + 16)
	out.WriteString("\033[H")
	out.WriteString(frame)
	out.WriteString("\033[J")
	_, _ = io.WriteString(d.out, out.String())
}

func formatDuration(dur time.Duration) string {
	secs := int(dur.Seconds())
	if secs < 60 {
		return fmt.Sprintf("%ds", secs)
	}
	mins, remSecs := secs/60, secs%60
	if mins < 60 {
		return fmt.Sprintf("%dm %02ds", mins, remSecs)
	}
	hours, remMins := mins/60, mins%60
	return fmt.Sprintf("%dh %02dm", hours, remMins)
}
