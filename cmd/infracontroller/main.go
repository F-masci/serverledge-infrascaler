package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"

	"syscall"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/infracontroller"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/api/monitoring"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/serverledge-faas/serverledge/internal/ui"
	"google.golang.org/grpc"
)

// main parses CLI flags, initializes the per-ring Infra Controller and the selected NodeProvider,
// synchronizes initial ring membership from etcd, and serves InfraControllerService over gRPC.
func main() {
	var (
		configFile       string
		listenAddr       string
		area             string
		ringID           string
		arch             string
		lbURL            string
		etcdAddr         string
		minNodes         int
		maxNodes         int
		bootTimeout      time.Duration
		drainTimeout     time.Duration
		termTimeout      time.Duration
		cooldown         time.Duration
		holdTimeout      time.Duration
		nodeMemMB        int64
		nodeCPUs         float64
		flavorsFile      string
		flavorsSpec      string
		flavorSelName    string
		flavorTargetU    float64
		flavorSafeU      float64
		idleWatts        float64
		busyWatts        float64
		bootWatts        float64
		drainWatts       float64
		standbyWatts     float64
		powerMeterKind   string
		raplPath         string
		powerHTTPPath    string
		powerPromURL     string
		powerPromQuery   string
		allocCostHr      float64
		standbyAllocCost float64
		standbyEnabled   bool
		maxStandbyNodes  int
		standbyTimeout   time.Duration
	)

	flag.StringVar(&configFile, "config", "", "optional Serverledge YAML config file")
	flag.StringVar(&listenAddr, "listen", ":50051", "gRPC listen address (host:port)")
	flag.StringVar(&area, "area", "ROME", "Serverledge registry area")
	flag.StringVar(&ringID, "ring-id", "amd64", "machine_tag / ring identifier managed by this controller")
	flag.StringVar(&arch, "arch", "", "physical CPU architecture of the pool (defaults to local GOARCH)")
	flag.StringVar(&lbURL, "lb-url", "http://127.0.0.1:1323", "Load Balancer HTTP base URL for /telemetry/rings")
	flag.StringVar(&etcdAddr, "etcd", "127.0.0.1:2379", "etcd endpoint passed to provisioned worker nodes")
	flag.IntVar(&minNodes, "min-nodes", 1, "minimum number of ready nodes in the pool")
	flag.IntVar(&maxNodes, "max-nodes", 4, "maximum acquirable node quota in the pool")
	flag.DurationVar(&bootTimeout, "boot-timeout", 60*time.Second, "maximum wait for a provisioned node to register in etcd")
	flag.DurationVar(&termTimeout, "termination-timeout", 30*time.Second, "maximum wait for provider deletion after drain or failed boot")
	flag.DurationVar(&drainTimeout, "drain-timeout", 30*time.Second, "maximum wait for in-flight requests to drain during scale-in")
	flag.DurationVar(&cooldown, "cooldown", 0, "minimum interval between consecutive scaling transitions")
	flag.DurationVar(&holdTimeout, "hold-timeout", 0, "per-ring request holding timeout for scale-to-zero (0 = use LB default or disabled)")
	flag.Int64Var(&nodeMemMB, "node-memory-mb", 1024, "memory capacity (MB) per provisioned worker node")
	flag.Float64Var(&nodeCPUs, "node-cpus", 2.0, "CPU capacity (cores) per provisioned worker node")
	flag.StringVar(&flavorsFile, "flavors-file", "", "optional JSON/YAML file defining selectable node flavors for this ring")
	flag.StringVar(&flavorsSpec, "flavors", "", "optional inline flavor spec (name:cpus:memory_mb[:weight],...)")
	flag.StringVar(&flavorSelName, "flavor-selector", "", "flavor selection methodology: static | deficit (defaults to deficit when multiple flavors are configured, static otherwise)")
	flag.Float64Var(&flavorTargetU, "flavor-target-util", 0.70, "target utilization threshold for deficit flavor selector")
	flag.Float64Var(&flavorSafeU, "flavor-safe-util", 0.80, "maximum post-removal utilization preferred by deficit flavor selector on scale-in")
	flag.Float64Var(&idleWatts, "idle-watts", 20.0, "idle power draw (W) of a ready node")
	flag.Float64Var(&busyWatts, "busy-watts", 60.0, "full-load power draw (W) of a ready node")
	flag.Float64Var(&bootWatts, "boot-watts", 45.0, "power draw (W) of a node while booting")
	flag.Float64Var(&drainWatts, "drain-watts", 25.0, "power draw (W) of a node while draining")
	flag.Float64Var(&standbyWatts, "standby-watts", 2.0, "power draw (W) of a suspended node in STANDBY")
	flag.StringVar(&powerMeterKind, "power-meter", "linear", "power meter backend: linear | rapl | http | prometheus")
	flag.StringVar(&raplPath, "rapl-path", power.DefaultRAPLDomainDir, "Linux sysfs RAPL domain directory (used when -power-meter=rapl)")
	flag.StringVar(&powerHTTPPath, "power-http-path", "/energy", "per-node HTTP energy counter path (used when -power-meter=http)")
	flag.StringVar(&powerPromURL, "power-prom-url", "", "Prometheus base URL (used when -power-meter=prometheus)")
	flag.StringVar(&powerPromQuery, "power-prom-query", power.DefaultKeplerContainerQuery, "PromQL template for cumulative container energy in Joules")
	flag.Float64Var(&allocCostHr, "alloc-cost-per-hour", 0.0, "optional non-energy allocation cost per node-hour")
	flag.Float64Var(&standbyAllocCost, "standby-alloc-cost-per-hour", 0.0, "optional allocation cost per node-hour while in STANDBY")
	flag.BoolVar(&standbyEnabled, "standby-enabled", false, "enable suspending drained nodes in STANDBY (requires StandbyNodeProvider support)")
	flag.IntVar(&maxStandbyNodes, "max-standby-nodes", 1, "maximum number of nodes kept in STANDBY by the scale-in heuristic")
	flag.DurationVar(&standbyTimeout, "standby-timeout", 30*time.Minute, "maximum time a node can remain in STANDBY before being terminated")

	providerCfg := provider.DefaultConfig()
	provider.RegisterFlags(flag.CommandLine, &providerCfg)

	logCfg := logging.DefaultConfig("ic")
	logging.RegisterFlags(flag.CommandLine, &logCfg)
	uiCfg := ui.DefaultConfig()
	ui.RegisterFlags(flag.CommandLine, &uiCfg)
	monitorAddr := flag.String("monitoring-listen", ":0", "HTTP monitoring host:port (defaults to gRPC host and automatic port, empty disables)")
	historyLimit := flag.Int("command-history-limit", 0, "terminal command receipts retained for idempotency (0 = unlimited)")
	flag.Parse()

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
	logger := baseLogger.With("ring", ringID)
	if uiCfg.Enabled && !tuiActive {
		logger.Warn("TUI requested but stderr is not a TTY; falling back to classic logging")
	}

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

	logger.Debug("starting infracontroller",
		"area", area,
		"provider", providerCfg.Kind,
		"listen", listenAddr,
		"etcd", etcdAddr,
		"lb_url", lbURL,
		"boot_timeout", bootTimeout,
		"drain_timeout", drainTimeout,
		"cooldown", cooldown,
		"standby_enabled", standbyEnabled,
	)

	if configFile != "" {
		config.ReadConfiguration(configFile)
	}
	if etcdAddr != "" {
		config.Set(config.ETCD_ADDRESS, etcdAddr)
	}

	// Register this Infra Controller in etcd under registry/<area>/__ic/<ring_id>/<key>
	// just like the Load Balancer registers under __lb.
	node.LocalNode = node.NewNodeID(node.NodeID{Area: area, MachineTag: ringID, Arch: arch})
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		fatal("failed to listen", "addr", listenAddr, "err", err)
	}

	defer listener.Close()
	var monitor net.Listener
	var monitorPort int
	if *monitorAddr != "" {
		addr := *monitorAddr
		if addr == ":0" {
			host, _, err := net.SplitHostPort(listenAddr)
			if err != nil {
				fatal("invalid gRPC listen address", "err", err)
			}
			addr = net.JoinHostPort(host, "0")
		}
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			fatal("failed to listen for monitoring", "addr", addr, "err", err)
		}
		monitor = listener
		defer monitor.Close()
		monitorPort = monitor.Addr().(*net.TCPAddr).Port
	}
	grpcPort := listener.Addr().(*net.TCPAddr).Port
	if err := registration.RegisterInfraController(grpcPort, holdTimeout.Seconds(), monitorPort); err != nil {
		fatal("failed to register in etcd", "etcd", etcdAddr, "err", err)
	}
	defer func() { _ = registration.Deregister() }()
	logger.Info("registered in etcd", "etcd", etcdAddr, "key", node.LocalNode.Key)

	nodeProvider, closeProvider, err := provider.New(providerCfg)
	if err != nil {
		fatal("failed to create node provider", "provider", providerCfg.Kind, "err", err)
	}
	defer func() { _ = closeProvider() }()

	powerFactory, err := power.NewFactory(power.Config{
		Kind: powerMeterKind,
		Profile: power.Profile{
			IdleWatts:    idleWatts,
			BusyWatts:    busyWatts,
			BootWatts:    bootWatts,
			DrainWatts:   drainWatts,
			StandbyWatts: standbyWatts,
		},
		RAPLPath:        raplPath,
		HTTPPath:        powerHTTPPath,
		PrometheusURL:   powerPromURL,
		PrometheusQuery: powerPromQuery,
	})
	if err != nil {
		fatal("failed to initialize power meter", "power_meter", powerMeterKind, "err", err)
	}
	powerTracker := power.NewTracker(powerFactory)
	costTracker := cost.NewTracker(cost.HourlyFactory(cost.Profile{
		CostPerNodeHour:        allocCostHr,
		StandbyCostPerNodeHour: standbyAllocCost,
	}))

	var flavors []flavor.NodeFlavor
	if flavorsFile != "" && flavorsSpec != "" {
		fatal("specify either -flavors-file or -flavors, not both")
	}
	if flavorsFile != "" {
		loaded, err := flavor.LoadFile(flavorsFile)
		if err != nil {
			fatal("failed to load flavors file", "file", flavorsFile, "err", err)
		}
		flavors = loaded
	} else if flavorsSpec != "" {
		parsed, err := flavor.ParseSpec(flavorsSpec)
		if err != nil {
			fatal("failed to parse -flavors", "spec", flavorsSpec, "err", err)
		}
		flavors = parsed
	}
	if flavorSelName == "" && len(flavors) > 1 {
		flavorSelName = flavor.SelectorDeficit
	}

	cfg := infracontroller.Config{
		CommandHistoryLimit: *historyLimit,
		PowerMeterKind:      powerMeterKind,
		CostMeterKind:       "hourly",
		Area:                area,
		RingID:              ringID,
		Arch:                arch,
		MinNodes:            minNodes,
		MaxNodes:            maxNodes,
		StandbyEnabled:      standbyEnabled,
		MaxStandbyNodes:     maxStandbyNodes,
		StandbyTimeout:      standbyTimeout,
		BootTimeout:         bootTimeout,
		DrainTimeout:        drainTimeout,
		TerminationTimeout:  termTimeout,
		Cooldown:            cooldown,
		LBBaseURL:           lbURL,
		EtcdAddress:         etcdAddr,
		NodeMemoryMB:        nodeMemMB,
		NodeCPUs:            nodeCPUs,
		Flavors:             flavors,
		FlavorSelectorName:  flavorSelName,
		FlavorSelectorConfig: flavor.SelectorConfig{
			TargetUtil: flavorTargetU,
			SafeUtil:   flavorSafeU,
		},
		PowerTracker: powerTracker,
		CostTracker:  costTracker,
		Logger:       baseLogger,
	}

	controller, err := infracontroller.NewController(cfg, nodeProvider)
	if err != nil {
		fatal("failed to initialize controller", "err", err)
	}
	defer controller.Close()

	// Import any worker nodes already registered in etcd for this ring before serving RPCs.
	syncCtx, syncCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := controller.SyncNodes(syncCtx); err != nil {
		logger.Warn("initial etcd sync failed", "err", err)
	}
	syncCancel()
	controller.StartEtcdWatch()
	if monitor != nil {
		server := &http.Server{
			Handler:           monitoring.Handler(controller, node.LocalNode.Key),
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		logger.Info("serving monitoring", "addr", monitor.Addr().String())
		go func() {
			if err := server.Serve(monitor); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("monitoring server failed", "err", err)
			}
		}()
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Shutdown(ctx); err != nil {
				logger.Warn("monitoring shutdown failed", "err", err)
			}
		}()
	}

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(infracontroller.LoggingUnaryInterceptor(logger)),
	)
	infracontroller.RegisterGRPCService(grpcServer, controller)

	if tuiActive {
		dashboard = controller.NewDashboard(infracontroller.DashboardMeta{
			ListenAddr:     listenAddr,
			ProviderKind:   providerCfg.Kind,
			PowerMeterKind: powerMeterKind,
		}, uiCfg, logBuf, tuiColor)
		dashboard.Start(context.Background())
		defer dashboard.Stop()
	}

	// Shut down the gRPC server gracefully on SIGINT/SIGTERM while letting in-flight work finish.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		if dashboard != nil {
			dashboard.SetStatus("stopping")
		}
		logger.Info("received signal; shutting down", "signal", sig.String())
		grpcServer.GracefulStop()
	}()

	logger.Info("serving gRPC",
		slog.String("addr", listenAddr),
		slog.String("area", area),
		slog.String("provider", providerCfg.Kind),
		slog.Int("min_nodes", minNodes),
		slog.Int("max_nodes", maxNodes),
		slog.Bool("standby", standbyEnabled),
	)
	if err := grpcServer.Serve(listener); err != nil {
		fatal("gRPC server error", "err", err)
	}
	logger.Info("shutdown complete")
}
