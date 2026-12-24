package infracontroller

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/logging"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	icstats "github.com/serverledge-faas/serverledge/internal/stats/infracontroller"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
)

// NodeState represents the lifecycle phase of a node managed by the Infra Controller.
type NodeState string

const (
	// NodeStateProvisioning means capacity has been requested and quota is reserved,
	// but the node has not yet registered in etcd as ready to serve traffic.
	NodeStateProvisioning NodeState = "provisioning"
	// NodeStateReady means the node is registered and eligible to serve invocations.
	NodeStateReady NodeState = "ready"
	// NodeStateDraining means the node has been deregistered and is waiting for
	// in-flight requests to finish before termination or suspension.
	NodeStateDraining NodeState = "draining"
	// NodeStateStandby means the node is suspended/paused (e.g. docker pause)
	// and can be resumed quickly on the next scale-out or wake-on-demand.
	NodeStateStandby NodeState = "standby"
)

// managedNode holds the controller's live lifecycle and utilization state for a single node.
type managedNode struct {
	Ref                provider.NodeRef
	Flavor             flavor.NodeFlavor
	State              NodeState
	ProvisionStartedAt time.Time
	ReadyAt            time.Time
	DrainStartedAt     time.Time
	SuspendOnDrain     bool
	StandbyStartedAt   time.Time
	standbyTimer       *time.Timer
	TotalCPUs          float64
	TotalMemMB         int64
	LastUsedCPU        float64
	LastUsedMemMB      int64
	LastCPUUtil        float64
	LastMemUtil        float64
	LastInFlight       int64
	LastSample         time.Time
	PollFailures       uint64
}

// commandBatchState tracks completion across 1..N concurrent node operations belonging to one ScalingCommand.
type commandBatchState struct {
	event     icstats.Command
	resumed   bool
	pending   int
	succeeded int
	failed    int
	firstErr  string
	multiNode bool
}

// Controller manages scaling, lifecycle transitions, quotas, idempotent command
// tracking, and observations for a single ring (machine_tag), supporting multiple node flavors.
type Controller struct {
	observeMu       sync.Mutex
	lastReset       time.Time
	lastObservation *infrascalerv1.RingObservation
	mu              sync.Mutex
	cfg             Config
	logger          *slog.Logger
	provider        provider.NodeProvider
	standbyProvider provider.StandbyNodeProvider
	flavorSelector  flavor.Selector
	powerTracker    *power.Tracker
	costTracker     *cost.Tracker
	httpClient      *http.Client

	nodes          map[string]*managedNode
	commands       map[string]*infrascalerv1.ScalingResult
	terminalIDs    []string
	nextTerminal   int
	commandBatches map[string]*commandBatchState
	lastTelemetry  lbtelemetry.RingTelemetrySnapshot
	stateVersion   int64
	metrics        icstats.Registry

	lastTransitionAt time.Time
	nextNodeSeq      uint64

	// bgCtx is canceled when Close() is called so in-flight background operations stop cleanly.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup
}

// NewController validates cfg and initializes a new per-ring Infra Controller.
func NewController(cfg Config, nodeProvider provider.NodeProvider) (*Controller, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid infra controller config: %w", err)
	}
	if nodeProvider == nil {
		return nil, fmt.Errorf("node provider is required")
	}

	powerTracker := cfg.PowerTracker
	if powerTracker == nil {
		powerTracker = power.NewTracker(nil)
	}
	costTracker := cfg.CostTracker
	if costTracker == nil {
		costTracker = cost.NewTracker(nil)
	}

	baseLogger := cfg.Logger
	if baseLogger == nil {
		baseLogger = logging.L()
	}
	logger := baseLogger.With("ring", cfg.RingID)

	var standbyProvider provider.StandbyNodeProvider
	if cfg.StandbyEnabled {
		if sp, ok := nodeProvider.(provider.StandbyNodeProvider); ok {
			standbyProvider = sp
		} else {
			logger.Warn("standby enabled in config, but provider does not implement StandbyNodeProvider; standby disabled",
				"provider", fmt.Sprintf("%T", nodeProvider),
			)
		}
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Controller{
		cfg:             cfg,
		logger:          logger,
		provider:        nodeProvider,
		standbyProvider: standbyProvider,
		flavorSelector:  cfg.FlavorSelector,
		powerTracker:    powerTracker,
		costTracker:     costTracker,
		httpClient:      &http.Client{Timeout: defaultHTTPTimeout},
		nodes:           make(map[string]*managedNode),
		commands:        make(map[string]*infrascalerv1.ScalingResult),
		commandBatches:  make(map[string]*commandBatchState),
		bgCtx:           bgCtx,
		bgCancel:        bgCancel,
	}, nil
}

// Close cancels background scaling goroutines, stops standby timers, and waits for them to finish.
func (c *Controller) Close() {
	c.logger.Debug("closing controller and waiting for background tasks")
	c.mu.Lock()
	for _, n := range c.nodes {
		if n.standbyTimer != nil {
			n.standbyTimer.Stop()
			n.standbyTimer = nil
		}
	}
	c.mu.Unlock()
	c.bgCancel()
	c.wg.Wait()
	c.logger.Debug("controller closed")
}
