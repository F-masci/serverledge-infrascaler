package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitConsoleAndFile(t *testing.T) {
	var consoleBuf bytes.Buffer
	logFile := filepath.Join(t.TempDir(), "nested", "ic.log")

	cfg := DefaultConfig("ic")
	cfg.Level = "debug"
	cfg.Color = "always"
	cfg.File = logFile
	cfg.ConsoleOut = &consoleBuf

	logger, closeFn, err := Init(cfg)
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer func() { _ = closeFn() }()

	ringLogger := logger.With("ring", "edge-x86")
	ringLogger.Debug("poll completed", "ready", 2)
	ringLogger.Info("serving gRPC", "addr", ":50051")
	ringLogger.Warn("sync warning", "err", errors.New("etcd timeout"))
	ringLogger.Error("provision failed", "node", "ROME-amd64-1", "err", errors.New("no tap"))

	if err := closeFn(); err != nil {
		t.Fatalf("closeFn failed: %v", err)
	}

	consoleOut := consoleBuf.String()
	if !strings.Contains(consoleOut, "\033[") {
		t.Errorf("expected ANSI color codes in console output, got:\n%s", consoleOut)
	}
	if !strings.Contains(consoleOut, "DBG") || !strings.Contains(consoleOut, "INF") || !strings.Contains(consoleOut, "WRN") || !strings.Contains(consoleOut, "ERR") {
		t.Errorf("expected all level badges in console output, got:\n%s", consoleOut)
	}
	if !strings.Contains(consoleOut, "ic") || !strings.Contains(consoleOut, "edge-x86") {
		t.Errorf("expected component and ring in console output, got:\n%s", consoleOut)
	}

	fileBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	fileOut := string(fileBytes)
	if strings.Contains(fileOut, "\033[") {
		t.Errorf("expected no ANSI escape codes in file output, got:\n%s", fileOut)
	}
	if !strings.Contains(fileOut, "[ic][edge-x86] provision failed") {
		t.Errorf("expected [ic][edge-x86] prefix in file output, got:\n%s", fileOut)
	}
	if strings.Contains(fileOut, "ring=edge-x86") {
		t.Errorf("expected ring not to be duplicated in attrs, got:\n%s", fileOut)
	}
}

func TestInitConsoleDisabledFileOnly(t *testing.T) {
	var consoleBuf bytes.Buffer
	logFile := filepath.Join(t.TempDir(), "only-file.jsonl")

	cfg := DefaultConfig("infracontroller")
	cfg.Console = false
	cfg.Format = "json"
	cfg.File = logFile
	cfg.ConsoleOut = &consoleBuf

	logger, closeFn, err := Init(cfg)
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	logger.Info("scale-out completed", "node", "n1")
	_ = closeFn()

	if consoleBuf.Len() != 0 {
		t.Errorf("expected empty console output when Console=false, got: %q", consoleBuf.String())
	}

	data, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(data), &rec); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", string(data), err)
	}
	if rec["component"] != "infracontroller" || rec["node"] != "n1" {
		t.Errorf("unexpected JSON payload: %v", rec)
	}
}

func TestInitSilentWhenConsoleFalseAndNoFile(t *testing.T) {
	var consoleBuf bytes.Buffer
	cfg := DefaultConfig("infracontroller")
	cfg.Console = false
	cfg.File = ""
	cfg.ConsoleOut = &consoleBuf

	logger, closeFn, err := Init(cfg)
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer func() { _ = closeFn() }()

	logger.Error("this should be discarded")
	if consoleBuf.Len() != 0 {
		t.Errorf("expected no output, got: %q", consoleBuf.String())
	}
}

func TestRegisterFlags(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg := DefaultConfig("infracontroller")
	RegisterFlags(fs, &cfg)

	err := fs.Parse([]string{"-log-level=debug", "-log-format=json", "-log-file=/tmp/a.log", "-log-console=false", "-log-color=never"})
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Level != "debug" || cfg.Format != "json" || cfg.File != "/tmp/a.log" || cfg.Console || cfg.Color != "never" {
		t.Errorf("unexpected parsed config: %+v", cfg)
	}
}
