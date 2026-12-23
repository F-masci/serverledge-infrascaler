package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/lb"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/mab"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/serverledge-faas/serverledge/internal/ui"
)

func registerTerminationHandler(e *echo.Echo, logger *slog.Logger, dashboard *ui.Dashboard, closeLog func() error) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-c
		if dashboard != nil {
			dashboard.SetStatus("stopping")
		}
		logger.Info("received signal; shutting down", "signal", sig.String())

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.Shutdown(ctx); err != nil {
			logger.Error("HTTP server shutdown error", "err", err)
		}
		_ = registration.Deregister()
		logger.Info("shutdown complete")
		if dashboard != nil {
			dashboard.Stop()
		}
		_ = closeLog()
		os.Exit(0)
	}()
}

func main() {
	var configFileName string
	flag.StringVar(&configFileName, "config", "", "optional Serverledge YAML config file")

	logCfg := logging.DefaultConfig("lb")
	logging.RegisterFlags(flag.CommandLine, &logCfg)
	uiCfg := ui.DefaultConfig()
	ui.RegisterFlags(flag.CommandLine, &uiCfg)
	flag.Parse()

	if configFileName == "" && flag.NArg() > 0 {
		configFileName = flag.Arg(0)
	}

	var logBuf *ui.LogBuffer
	tuiActive := uiCfg.Enabled && ui.IsTTY(os.Stderr)
	tuiColor := logging.ShouldUseColor(logCfg.Color, os.Stderr)
	if tuiActive {
		lvl, err := logging.ParseLevel(logCfg.Level)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid logging configuration: %v\n", err)
			os.Exit(1)
		}
		logBuf = ui.NewLogBuffer(uiCfg.LogLines)
		logCfg.Console = false
		logCfg.ExtraHandler = logBuf.Handler(lvl, tuiColor)
	}

	baseLogger, closeLog, err := logging.Init(logCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid logging configuration: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = closeLog() }()

	if uiCfg.Enabled && !tuiActive {
		baseLogger.Warn("TUI requested but stderr is not a TTY; falling back to classic logging")
	}

	config.ReadConfiguration(configFileName)

	myArea := config.GetString(config.REGISTRY_AREA, "ROME")
	logger := baseLogger.With("scope", myArea)
	slog.SetDefault(logger)

	var dashboard *ui.Dashboard
	fatal := func(msg string, args ...any) {
		logger.Error(msg, args...)
		if dashboard != nil {
			dashboard.Stop()
		} else if tuiActive && logBuf != nil {
			for _, line := range logBuf.Lines() {
				fmt.Fprintln(os.Stderr, line)
			}
		}
		_ = closeLog()
		os.Exit(1)
	}

	node.LocalNode = node.NewNodeID(node.NodeID{Area: myArea})

	etcdAddr := config.GetString(config.ETCD_ADDRESS, "localhost:2379")
	if err := registration.RegisterLoadBalancer(); err != nil {
		fatal("failed to register in etcd", "etcd", etcdAddr, "err", err)
	}
	logger.Info("registered in etcd", "etcd", etcdAddr, "key", node.LocalNode.Key)

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	if tuiActive {
		// Prevent Echo's default stdout/stderr logger from corrupting the TUI alternate screen.
		e.Logger.SetOutput(io.Discard)
		stdErrLog := slog.NewLogLogger(logger.Handler(), slog.LevelError)
		e.StdLogger = stdErrLog
		e.Server.ErrorLog = stdErrLog
	}
	e.Use(middleware.RecoverWithConfig(middleware.RecoverConfig{
		DisablePrintStack: tuiActive,
	}))

	if err := mab.ValidateRewardConfiguration(); err != nil {
		fatal("invalid MAB reward configuration", "err", err)
	}

	mab.InitBanditManager()
	lb.RegisterTransferControlRoutes(e)

	if tuiActive {
		dashboard = lb.NewDashboard(lb.DashboardMeta{
			Area:       myArea,
			ConfigFile: configFileName,
		}, uiCfg, logBuf, tuiColor)
		dashboard.Start(context.Background())
		defer dashboard.Stop()
	}

	// Register a signal handler to cleanup things on termination
	registerTerminationHandler(e, logger, dashboard, closeLog)

	lb.StartReverseProxy(e, myArea)
}
