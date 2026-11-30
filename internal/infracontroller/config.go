package infracontroller

import (
	"fmt"
	"runtime"
	"time"
)

const (
	defaultBootTime          = 15 * time.Second
	defaultBootTimeout       = 60 * time.Second
	defaultDrainTimeout      = 30 * time.Second
	defaultDrainPollInterval = 250 * time.Millisecond
	defaultHTTPTimeout       = 3 * time.Second
	defaultNodeMemoryMB      = 1024
	defaultNodeCPUs          = 2.0
)

// PowerProfile defines the per-node power model (in Watts) and optional hourly
// allocation tariff used to integrate infrastructure cost over each interval Delta.
type PowerProfile struct {
	// IdleWatts is the steady-state power draw of a ready node at 0% CPU utilization.
	IdleWatts float64
	// BusyWatts is the power draw of a ready node at 100% CPU utilization.
	BusyWatts float64
	// BootWatts is the power draw while a node is provisioning/booting.
	BootWatts float64
	// DrainWatts is the power draw while a node is draining in-flight requests.
	DrainWatts float64
	// AllocationCostPerNodeHour is an optional non-energy holding cost per allocated node-hour.
	AllocationCostPerNodeHour float64
}

// Config holds the runtime parameters for a single per-ring Infra Controller instance.
type Config struct {
	// Area is the Serverledge registry area (e.g. "ROME").
	Area string
	// RingID is the machine_tag identifying the homogeneous pool managed by this controller.
	RingID string
	// Arch is the physical CPU architecture of the pool (defaults to runtime.GOARCH).
	Arch string

	// MinNodes and MaxNodes bound the pool size and define the acquirable quota.
	MinNodes int
	MaxNodes int

	// BootTime is the expected node activation time used for est_remaining_boot_s.
	BootTime time.Duration
	// BootTimeout is the maximum wait for a newly provisioned node to register in etcd.
	BootTimeout time.Duration
	// DrainTimeout is the maximum wait for in-flight requests to finish during scale-in.
	DrainTimeout time.Duration
	// DrainPollInterval controls how frequently the controller polls a draining node.
	DrainPollInterval time.Duration
	// Cooldown is the minimum time required between consecutive scaling transitions.
	Cooldown time.Duration

	// LBBaseURL is the HTTP base URL of the Load Balancer exposing /telemetry/rings/:ring.
	LBBaseURL string
	// EtcdAddress is passed to newly provisioned Serverledge nodes.
	EtcdAddress string

	// NodeMemoryMB and NodeCPUs describe the homogeneous resource capacity of nodes in this ring.
	NodeMemoryMB int64
	NodeCPUs     float64

	// Power configures the power/cost accounting model for this ring.
	Power PowerProfile
}

// Validate checks that required configuration fields are present and consistent,
// and fills sensible defaults for optional timing and resource parameters.
func (c *Config) Validate() error {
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
	return nil
}

// applyDefaults populates omitted optional fields with safe operational defaults.
func (c *Config) applyDefaults() {
	if c.Arch == "" {
		c.Arch = runtime.GOARCH
	}
	if c.BootTime <= 0 {
		c.BootTime = defaultBootTime
	}
	if c.BootTimeout <= 0 {
		c.BootTimeout = defaultBootTimeout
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
	if c.Power.BusyWatts < c.Power.IdleWatts {
		c.Power.BusyWatts = c.Power.IdleWatts
	}
	if c.Power.BootWatts <= 0 {
		c.Power.BootWatts = c.Power.IdleWatts
	}
	if c.Power.DrainWatts <= 0 {
		c.Power.DrainWatts = c.Power.IdleWatts
	}
}
