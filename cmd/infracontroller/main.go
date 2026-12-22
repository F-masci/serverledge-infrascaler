package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/infracontroller"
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

// main parses CLI flags, initializes the per-ring Infra Controller and DockerNodeProvider,
// synchronizes initial ring membership from etcd, and serves InfraControllerService over gRPC.
func main() {
	var (
		configFile    string
		listenAddr    string
		area          string
		ringID        string
		arch          string
		lbURL         string
		etcdAddr      string
		minNodes      int
		maxNodes      int
		bootTimeout   time.Duration
		drainTimeout  time.Duration
		cooldown      time.Duration
		holdTimeout   time.Duration
		nodeMemMB     int64
		nodeCPUs      float64
		flavorsFile   string
		flavorsSpec   string
		flavorSelName string
		flavorTargetU float64
		flavorSafeU   float64
		idleWatts     float64
		busyWatts         float64
		bootWatts         float64
		drainWatts        float64
		standbyWatts      float64
		powerMeterKind    string
		raplPath          string
		powerHTTPPath     string
		powerPromURL      string
		powerPromQuery    string
		allocCostHr       float64
		standbyAllocCost  float64
		standbyEnabled    bool
		maxStandbyNodes   int
		standbyTimeout    time.Duration
		providerKind      string
		dockerImage       string
		dockerNetwork     string
		dockerNetworkMode string
		dockerSocket      string
		dockerGID         string
		dockerSecurityOpt string
		baseAPIPort       int
		baseUDPPort       int
		fcBin             string
		fcKernel          string
		fcRootfs          string
		fcWorkDir         string
		fcSubnet          string
		fcGateway         string
		fcFirstOctet      int
		fcTapPrefix       string
		fcMemOverheadMB   int64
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
	flag.StringVar(&providerKind, "provider", "docker", "node provider backend: docker | firecracker")
	flag.StringVar(&dockerImage, "docker-image", "serverledge:latest", "Docker image used by DockerNodeProvider")
	flag.StringVar(&dockerNetwork, "docker-network", "", "optional Docker bridge network for provisioned worker containers")
	flag.StringVar(&dockerNetworkMode, "docker-network-mode", "", "optional Docker network mode (e.g. host)")
	flag.StringVar(&dockerSocket, "docker-socket", "/var/run/docker.sock", "host Docker socket mounted into worker containers")
	flag.StringVar(&dockerGID, "docker-gid", "", "optional numeric GID added via group_add for Docker socket access")
	flag.StringVar(&dockerSecurityOpt, "docker-security-opt", "", "optional container security_opt (e.g. label=disable)")
	flag.IntVar(&baseAPIPort, "base-api-port", 13320, "starting HTTP API port for provisioned worker containers")
	flag.IntVar(&baseUDPPort, "base-udp-port", 19890, "starting UDP status port for provisioned worker containers")
	flag.StringVar(&fcBin, "fc-bin", "firecracker", "path to the firecracker binary (used when -provider=firecracker)")
	flag.StringVar(&fcKernel, "fc-kernel", "", "path to uncompressed Linux vmlinux kernel image (used when -provider=firecracker)")
	flag.StringVar(&fcRootfs, "fc-rootfs", "", "path to base ext4 rootfs image (used when -provider=firecracker)")
	flag.StringVar(&fcWorkDir, "fc-workdir", "/tmp/serverledge-firecracker", "working directory for microVM sockets, logs, and CoW rootfs clones")
	flag.StringVar(&fcSubnet, "fc-subnet", "172.20.0", "IPv4 /24 subnet prefix for microVM guests")
	flag.StringVar(&fcGateway, "fc-gateway", "172.20.0.1", "host bridge IPv4 gateway reachable from microVMs")
	flag.IntVar(&fcFirstOctet, "fc-first-octet", 10, "starting last IPv4 octet allocated to microVMs")
	flag.StringVar(&fcTapPrefix, "fc-tap-prefix", "tap-sl", "prefix of pre-created host TAP interfaces (e.g. tap-sl0, tap-sl1...)")
	flag.Int64Var(&fcMemOverheadMB, "fc-mem-overhead-mb", 256, "extra guest RAM (MB) reserved for Linux + dockerd inside each microVM")

	logCfg := logging.DefaultConfig("ic")
	logging.RegisterFlags(flag.CommandLine, &logCfg)
	uiCfg := ui.DefaultConfig()
	ui.RegisterFlags(flag.CommandLine, &uiCfg)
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
		"provider", providerKind,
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
	node.LocalNode = node.NewRandomIdentifier(area)
	node.LocalNode.MachineTag = ringID
	if arch != "" {
		node.LocalNode.Arch = arch
	}
	grpcPort := parseListenPort(listenAddr)
	if err := registration.RegisterInfraController(grpcPort, holdTimeout.Seconds()); err != nil {
		fatal("failed to register in etcd", "etcd", etcdAddr, "err", err)
	}
	defer func() { _ = registration.Deregister() }()
	logger.Info("registered in etcd", "etcd", etcdAddr, "key", node.LocalNode.Key)

	var (
		nodeProvider  provider.NodeProvider
		closeProvider func() error
	)
	switch providerKind {
	case "docker":
		var securityOpts []string
		if dockerSecurityOpt != "" {
			securityOpts = append(securityOpts, dockerSecurityOpt)
		}
		dp, dpErr := provider.NewDockerNodeProvider(provider.DockerProviderConfig{
			Image:            dockerImage,
			Network:          dockerNetwork,
			NetworkMode:      dockerNetworkMode,
			DockerSocketPath: dockerSocket,
			DockerGID:        dockerGID,
			SecurityOpt:      securityOpts,
			BaseAPIPort:      baseAPIPort,
			BaseUDPPort:      baseUDPPort,
		})
		nodeProvider, closeProvider, err = dp, func() error { return dp.Close() }, dpErr
	case "firecracker":
		fp, fpErr := provider.NewFirecrackerNodeProvider(provider.FirecrackerProviderConfig{
			FirecrackerBin:   fcBin,
			KernelImagePath:  fcKernel,
			BaseRootfsPath:   fcRootfs,
			WorkDir:          fcWorkDir,
			SubnetPrefix:     fcSubnet,
			GatewayIP:        fcGateway,
			FirstHostOctet:   fcFirstOctet,
			TapPrefix:        fcTapPrefix,
			MemoryOverheadMB: fcMemOverheadMB,
		})
		nodeProvider, closeProvider, err = fp, func() error { return fp.Close() }, fpErr
	default:
		fatal("unsupported provider", "provider", providerKind, "supported", "docker,firecracker")
	}
	if err != nil {
		fatal("failed to create node provider", "provider", providerKind, "err", err)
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
		Area:               area,
		RingID:             ringID,
		Arch:               arch,
		MinNodes:           minNodes,
		MaxNodes:           maxNodes,
		StandbyEnabled:     standbyEnabled,
		MaxStandbyNodes:    maxStandbyNodes,
		StandbyTimeout:     standbyTimeout,
		BootTimeout:        bootTimeout,
		DrainTimeout:       drainTimeout,
		Cooldown:           cooldown,
		LBBaseURL:          lbURL,
		EtcdAddress:        etcdAddr,
		NodeMemoryMB:       nodeMemMB,
		NodeCPUs:           nodeCPUs,
		Flavors:            flavors,
		FlavorSelectorName: flavorSelName,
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

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		fatal("failed to listen", "addr", listenAddr, "err", err)
	}

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(infracontroller.LoggingUnaryInterceptor(logger)),
	)
	infracontroller.RegisterGRPCService(grpcServer, controller)

	if tuiActive {
		dashboard = controller.NewDashboard(infracontroller.DashboardMeta{
			ListenAddr:     listenAddr,
			ProviderKind:   providerKind,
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
		slog.String("provider", providerKind),
		slog.Int("min_nodes", minNodes),
		slog.Int("max_nodes", maxNodes),
		slog.Bool("standby", standbyEnabled),
	)
	if err := grpcServer.Serve(listener); err != nil {
		fatal("gRPC server error", "err", err)
	}
	logger.Info("shutdown complete")
}

// parseListenPort extracts the TCP port number from a host:port listen address.
func parseListenPort(listenAddr string) int {
	_, portStr, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return 50051
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 {
		return 50051
	}
	return port
}
