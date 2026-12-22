package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/metrics"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
	"github.com/serverledge-faas/serverledge/internal/telemetry"
	"github.com/serverledge-faas/serverledge/internal/ui"
	"github.com/serverledge-faas/serverledge/internal/workflow"
)

func main() {
	var (
		configFileName string
		apiPort        int
		udpPort        int
		areaOverride   string
		tagOverride    string
		nodeIDOverride string
	)
	flag.StringVar(&configFileName, "config", "", "optional Serverledge YAML config file")
	flag.IntVar(&apiPort, "port", 0, "override HTTP API port (0 = use config file/default)")
	flag.IntVar(&udpPort, "udp-port", 0, "override UDP status port (0 = use config file/default)")
	flag.StringVar(&areaOverride, "area", "", "override registry area (empty = use config file/default)")
	flag.StringVar(&tagOverride, "tag", "", "override machine_tag / ring (empty = use config file/default)")
	flag.StringVar(&nodeIDOverride, "node-id", "", "override registry node ID (empty = use config file/random)")

	logCfg := logging.DefaultConfig("node")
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
	if apiPort > 0 {
		config.Set(config.API_PORT, apiPort)
	}
	if udpPort > 0 {
		config.Set(config.LISTEN_UDP_PORT, udpPort)
	}
	if areaOverride != "" {
		config.Set(config.REGISTRY_AREA, areaOverride)
	}
	if tagOverride != "" {
		config.Set(config.MACHINE_TAG, tagOverride)
	}
	if nodeIDOverride != "" {
		config.Set(config.REGISTRY_NODE_ID, nodeIDOverride)
	}

	//setting up cache parameters
	api.CacheSetup()

	// register to etcd, this way server is visible to the others under a given local area
	myArea := config.GetString(config.REGISTRY_AREA, "ROME")
	myId := config.GetString(config.REGISTRY_NODE_ID, "")
	if myId == "" {
		node.LocalNode = node.NewRandomIdentifier(myArea)
	} else {
		node.LocalNode = node.NewIdentifier(
			myId,
			myArea,
			config.GetString(config.MACHINE_TAG, runtime.GOARCH),
		)
	}

	myArch := config.GetString(config.NODE_ARCHITECTURE, "")
	if myArch != "" {
		node.LocalNode.Arch = myArch // otherwise, the auto-detected value is kept
	}

	logger := baseLogger.With("scope", node.LocalNode.Key)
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

	logger.Info("local node initialized",
		"area", node.LocalNode.Area,
		"tag", node.LocalNode.MachineTag,
		"arch", node.LocalNode.Arch,
	)

	etcdAddr := config.GetString(config.ETCD_ADDRESS, "localhost:2379")
	err = registration.RegisterNode()
	if err != nil {
		fatal("failed to register in etcd", "etcd", etcdAddr, "err", err)
	}
	logger.Info("registered in etcd", "etcd", etcdAddr, "key", node.LocalNode.Key)

	metrics.Init()

	tracingEnabled := config.GetBool(config.TRACING_ENABLED, false)
	if tracingEnabled {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()

		tracesOutfile := config.GetString(config.TRACING_OUTFILE, "")
		if len(tracesOutfile) < 1 {
			tracesOutfile = fmt.Sprintf("traces-%s.json", time.Now().Format("20060102-150405"))
		}
		logger.Info("enabling OpenTelemetry tracing", "outfile", tracesOutfile)
		otelShutdown, err := telemetry.SetupOTelSDK(ctx, tracesOutfile)
		if err != nil {
			fatal("failed to initialize OpenTelemetry SDK", "err", err)
		}
		// Handle shutdown properly so nothing leaks.
		defer func() {
			err = errors.Join(err, otelShutdown(context.Background()))
		}()
	}

	e := echo.New()

	// Function scheduling policy
	schedulingPolicy := api.CreateSchedulingPolicy()
	go scheduling.Run(schedulingPolicy)

	// Workflow offloading policy
	workflow.CreateOffloadingPolicy()

	err = registration.StartMonitoring()
	if err != nil {
		fatal("failed to start registration monitoring", "err", err)
	}

	if tuiActive {
		dashboard = node.NewDashboard(node.DashboardMeta{
			ConfigFile:       configFileName,
			SchedulingPolicy: config.GetString(config.SCHEDULING_POLICY, "default"),
			TracingEnabled:   tracingEnabled,
		}, uiCfg, logBuf, tuiColor)
		dashboard.Start(context.Background())
		defer dashboard.Stop()
	}

	// Register a signal handler to cleanup things on termination
	api.RegisterTerminationHandler(e, func() {
		if dashboard != nil {
			dashboard.Stop()
		}
		_ = closeLog()
	})

	api.StartAPIServer(e)
}
