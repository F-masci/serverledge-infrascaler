package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/monitoring/api"
	"github.com/serverledge-faas/serverledge/internal/monitoring/collector"
	"github.com/serverledge-faas/serverledge/internal/monitoring/discovery"
	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/monitoring/store"
	web "github.com/serverledge-faas/serverledge/web/monitoring"
	client "go.etcd.io/etcd/client/v3"
)

func main() {
	if err := run(); err != nil {
		logging.L().Error("monitoring stopped", "err", err)
		os.Exit(1)
	}
}

// Validate the polling limits before opening etcd, the collector and the HTTP listener.
func run() (result error) {
	record := flag.String("record", "", "new JSONL file for completed rounds")
	runID := flag.String("run-id", "", "experiment identifier (defaults to monitor instance)")
	area := flag.String("area", "ROME", "registry area")
	endpoints := flag.String("etcd", "localhost:2379", "comma-separated etcd endpoints")
	addr := flag.String("listen", "127.0.0.1:8080", "dashboard listen address")
	interval := flag.Duration("interval", 2*time.Second, "poll interval")
	stale := flag.Duration("stale", 6*time.Second, "maximum sample age")
	timeout := flag.Duration("timeout", time.Second, "per-component HTTP timeout")
	functions := flag.Int("function-limit", 128, "maximum function histories (1–1024)")
	history := flag.Duration("history", 5*time.Minute, "live history duration")
	parallel := flag.Int("parallel", 16, "maximum concurrent requests")
	reconcile := flag.Duration("reconcile", 30*time.Second, "registry reconciliation period")
	cfg := logging.DefaultConfig("monitoring")
	logging.RegisterFlags(flag.CommandLine, &cfg)
	flag.Parse()
	if *functions < 1 || *functions > 1024 || *area == "" || strings.Contains(*area, "/") || *interval < 100*time.Millisecond || *timeout <= 0 || *history < *interval || *history / *interval > 3600 || *stale < *interval || *parallel < 1 || *parallel > 256 || *reconcile < time.Second {
		return fmt.Errorf("invalid area, timings or concurrency (history must hold 1 to 3600 samples)")
	}
	logger, closeLog, err := logging.Init(cfg)
	if err != nil {
		return err
	}
	defer closeLog()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	etcd, err := client.New(client.Config{
		Endpoints:   strings.Split(*endpoints, ","),
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		return err
	}
	defer etcd.Close()
	db := store.New(*area, *interval, *stale, int(*history / *interval))
	db.FunctionLimit = *functions
	reg := discovery.Registry{Client: etcd, Area: *area, Reconcile: *reconcile}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConns = max(100, *parallel)
	h := &http.Client{
		Timeout:       *timeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer h.CloseIdleConnections()
	pool := collector.Collector{
		Area:     *area,
		Store:    db,
		Parallel: *parallel,
		Interval: *interval,
		Client:   h,
		OnRound:  db.Publish,
	}
	var writeErr error
	if *record != "" {
		file, err := os.OpenFile(*record, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, writeErr, file.Close()) }()
		encoder := json.NewEncoder(file)
		pool.OnRound = func(at time.Time, round model.Round) {
			frame := db.PublishFrame(at, round, *runID)
			if frame.Run == "" {
				frame.Run = frame.Instance
			}
			if err := encoder.Encode(frame); err != nil {
				writeErr = fmt.Errorf("record monitoring round: %w", err)
				stop()
			}
		}
		logger.Info("recording monitoring rounds", "path", *record)
	}
	go reg.Run(ctx, db.Reconcile)
	finished := make(chan struct{})
	go func() { defer close(finished); pool.Run(ctx) }()
	defer func() { stop(); <-finished }()
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	api.Routes(ctx, e, db)
	e.GET("/*", echo.WrapHandler(web.Handler()))
	e.Server.ReadHeaderTimeout = 5 * time.Second
	e.Server.IdleTimeout = 60 * time.Second
	logger.Info("serving zone monitor", "area", *area, "address", *addr, "interval", *interval)
	done := make(chan error, 1)
	go func() { done <- e.Start(*addr) }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return e.Shutdown(shutdown)
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
