package ui

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/logging"
)

func TestLogBufferRetainsLastNLines(t *testing.T) {
	buf := NewLogBuffer(3)
	logger := slog.New(buf.Handler(slog.LevelDebug, false)).With("component", "ic", "ring", "edge-x86")

	logger.Info("msg 1")
	logger.Info("msg 2")
	logger.Warn("msg 3")
	logger.Error("msg 4")

	lines := buf.Lines()
	if len(lines) != 3 {
		t.Fatalf("expected 3 buffered lines, got %d", len(lines))
	}
	if !strings.Contains(lines[0], "msg 2") || !strings.Contains(lines[1], "msg 3") || !strings.Contains(lines[2], "msg 4") {
		t.Errorf("unexpected buffered lines: %#v", lines)
	}
	if !strings.Contains(lines[2], "[ic][edge-x86]") {
		t.Errorf("expected formatted prefix in buffered log line, got: %q", lines[2])
	}
}

func TestDashboardRenderFrameIncludesConfigMetricsAndLogs(t *testing.T) {
	buf := NewLogBuffer(10)
	cfg := logging.DefaultConfig("ic")
	cfg.Console = false
	cfg.ExtraHandler = buf.Handler(slog.LevelInfo, false)

	logger, closeFn, err := logging.Init(cfg)
	if err != nil {
		t.Fatalf("logging.Init failed: %v", err)
	}
	defer func() { _ = closeFn() }()

	logger.With("ring", "edge-x86").Info("serving gRPC", "addr", ":50051")

	dash := NewDashboard(DashboardOptions{
		Title: "ic · edge-x86",
		StaticConfig: []KV{
			{Key: "Area", Value: "ROME"},
			{Key: "Provider", Value: "firecracker"},
		},
		MetricsProvider: func() []Section {
			return []Section{
				{
					Title: "Pool & Activity",
					Items: []KV{
						{Key: "Nodes", Value: "1 ready"},
						{Key: "Scale-Out", Value: "2 ok"},
					},
				},
			}
		},
		Logs:  buf,
		Color: false,
	})

	frame := dash.RenderFrame(90, 24)
	for _, want := range []string{"ic · edge-x86", "ROME", "firecracker", "Pool & Activity", "1 ready", "─ Logs ─", "serving gRPC"} {
		if !strings.Contains(frame, want) {
			t.Errorf("expected %q in rendered frame:\n%s", want, frame)
		}
	}
	if lines := strings.Count(frame, "\n") + 1; lines != 24 {
		t.Errorf("expected rendered frame to fill terminal height (24 rows), got %d rows", lines)
	}
}

func TestTruncateANSIPreservesWidth(t *testing.T) {
	colored := "\033[1;31mERROR\033[0m very long message that should be clipped"
	got := truncateANSI(colored, 15)
	if v := visibleLen(got); v != 15 {
		t.Errorf("expected visibleLen=15, got %d (%q)", v, got)
	}
	if !strings.HasSuffix(got, "…") {
		t.Errorf("expected ellipsis suffix, got %q", got)
	}
}
