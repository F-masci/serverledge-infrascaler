package infracontroller

import (
	"fmt"
	"log/slog"
	"runtime"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
)

const (
	defaultBootTimeout       = 60 * time.Second
	defaultDrainTimeout      = 30 * time.Second
	defaultDrainPollInterval = 250 * time.Millisecond
	defaultStandbyTimeout    = 30 * time.Minute
	defaultHTTPTimeout       = 3 * time.Second
	defaultNodeMemoryMB      = 1024
	defaultNodeCPUs          = 2.0
)

// Config holds the runtime parameters for a single per-ring Infra Controller instance.
type Config struct {
	// CommandHistoryLimit limits terminal receipts. Zero preserves lifetime deduplication.
	CommandHistoryLimit           int
	PowerMeterKind, CostMeterKind string
	// Area is the Serverledge registry area (e.g. "ROME").
	Area string
	// RingID is the machine_tag identifying the homogeneous pool managed by this controller.
	RingID string
	// Arch is the physical CPU architecture of the pool (defaults to runtime.GOARCH).
	Arch string

	// MinNodes and MaxNodes bound the pool size and define the acquirable quota.
	MinNodes int
	MaxNodes int

	// StandbyEnabled enables suspending drained nodes into STANDBY instead of terminating
	// them, provided the configured NodeProvider implements StandbyNodeProvider.
	StandbyEnabled bool
	// MaxStandbyNodes bounds how many nodes the simple scale-in heuristic keeps in STANDBY.
	MaxStandbyNodes int
	// StandbyTimeout is the maximum time a node can remain in STANDBY before being terminated
	// automatically (defaults to 30m when StandbyEnabled is true).
	StandbyTimeout time.Duration

	// BootTimeout is the maximum wait for a newly provisioned node to register in etcd.
	BootTimeout time.Duration
	// DrainTimeout is the maximum wait for in-flight requests to finish during scale-in.
	DrainTimeout time.Duration
	// TerminationTimeout bounds provider deletion after drain and failed boot cleanup.
	TerminationTimeout time.Duration
	// DrainPollInterval controls how frequently the controller polls a draining node.
	DrainPollInterval time.Duration
	// Cooldown is the minimum time required between consecutive scaling transitions.
	Cooldown time.Duration

	// LBBaseURL is the HTTP base URL of the Load Balancer exposing /telemetry/rings/:ring.
	LBBaseURL string
	// EtcdAddress is passed to newly provisioned Serverledge nodes.
	EtcdAddress string

	// NodeMemoryMB and NodeCPUs describe the default resource capacity of nodes in this ring
	// when Flavors is empty (homogeneous ring).
	NodeMemoryMB int64
	NodeCPUs     float64

	// Flavors defines the catalog of selectable node sizes for this ring.
	// When empty, Validate populates a single default flavor from NodeMemoryMB and NodeCPUs with Weight=1.
	Flavors []flavor.NodeFlavor
	// FlavorSelector selects node flavors on scale-out and consolidation candidates on scale-in.
	// When nil, Validate defaults to StaticSelector.
	FlavorSelector flavor.Selector
	// FlavorSelectorName optionally selects a built-in flavor.Selector when FlavorSelector is nil.
	FlavorSelectorName string
	// FlavorSelectorConfig configures thresholds for built-in flavor.Selector implementations.
	FlavorSelectorConfig flavor.SelectorConfig

	// PowerTracker manages per-node electrical energy meters (defaults to a zero-watt LinearFactory Tracker).
	PowerTracker *power.Tracker
	// CostTracker manages per-node monetary cost meters (defaults to a zero-cost HourlyFactory Tracker).
	CostTracker *cost.Tracker

	// Logger overrides the controller's structured logger (defaults to logging.L()).
	Logger *slog.Logger
}

// Validate checks that required configuration fields are present and consistent,
// and fills sensible defaults for optional timing and resource parameters.
func (c *Config) Validate() error {
	if c.CommandHistoryLimit < 0 {
		return fmt.Errorf("command history limit cannot be negative")
	}
	if c.Area == "" {
		return fmt.Errorf("area is required")
	}
	if c.RingID == "" {
		return fmt.Errorf("ring_id is required")
	}
	if c.MinNodes < 0 {
		return fmt.Errorf("min_nodes must be >= 0, got %d", c.MinNodes)
	}
	if c.MaxNodes < 1 {
		return fmt.Errorf("max_nodes must be >= 1, got %d", c.MaxNodes)
	}
	if c.MinNodes > c.MaxNodes {
		return fmt.Errorf("min_nodes (%d) cannot exceed max_nodes (%d)", c.MinNodes, c.MaxNodes)
	}

	c.applyDefaults()

	if len(c.Flavors) == 0 {
		c.Flavors = []flavor.NodeFlavor{
			{
				Name:     "default",
				MemoryMB: c.NodeMemoryMB,
				CPUs:     c.NodeCPUs,
				Weight:   1,
			},
		}
	}
	normalized, err := flavor.Normalize(c.Flavors)
	if err != nil {
		return fmt.Errorf("invalid flavors: %w", err)
	}
	c.Flavors = normalized

	if c.FlavorSelector == nil {
		sel, err := flavor.NewSelector(c.FlavorSelectorName, c.FlavorSelectorConfig)
		if err != nil {
			return fmt.Errorf("invalid flavor selector: %w", err)
		}
		c.FlavorSelector = sel
	}
	return nil
}

// applyDefaults populates omitted optional fields with safe operational defaults.
func (c *Config) applyDefaults() {
	if c.Arch == "" {
		c.Arch = runtime.GOARCH
	}
	if c.BootTimeout <= 0 {
		c.BootTimeout = defaultBootTimeout
	}
	if c.TerminationTimeout <= 0 {
		c.TerminationTimeout = 30 * time.Second
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = defaultDrainTimeout
	}
	if c.DrainPollInterval <= 0 {
		c.DrainPollInterval = defaultDrainPollInterval
	}
	if c.NodeMemoryMB <= 0 {
		c.NodeMemoryMB = defaultNodeMemoryMB
	}
	if c.NodeCPUs <= 0 {
		c.NodeCPUs = defaultNodeCPUs
	}
	if c.StandbyEnabled && c.MaxStandbyNodes <= 0 {
		c.MaxStandbyNodes = 1
	}
	if c.StandbyEnabled && c.StandbyTimeout <= 0 {
		c.StandbyTimeout = defaultStandbyTimeout
	}
}
