package infracontroller

import (
	"context"
	"errors"
	"sort"
	"time"

	icstats "github.com/serverledge-faas/serverledge/internal/stats/infracontroller"
)

// ControllerStats is a point-in-time snapshot of the Infra Controller's pool state,
// telemetry, and scaling action counters for live monitoring (e.g. TUI).
type ControllerStats struct {
	ReadyNodes        int
	ProvisioningNodes int
	DrainingNodes     int
	StandbyNodes      int
	RemainingQuota    int
	MinNodes          int
	MaxNodes          int
	AvgCPUUtil        float64
	AvgMemUtil        float64
	StateVersion      int64

	RecentArrivals     int64
	BacklogCount       int64
	IntervalRejections int64
	LastEnergyKWh      float64
	LastAllocCost      float64

	icstats.Snapshot
	Area, RingID, Arch, PowerMeter, CostMeter string
	SampledAt                                 time.Time
	CanScaleOut, CanScaleIn, LBConfigured     bool
	CooldownRemaining                         time.Duration
	ReceiptLimit, Receipts                    int
	Active                                    []icstats.Command
	Nodes                                     []NodeStats
	Pool                                      PoolStats
	ByFlavor                                  map[string]*PoolStats
}

type NodeStats struct {
	ID, Flavor                   string
	State                        NodeState
	Weight                       int
	Since, LastSample            time.Time
	PollFailures                 uint64
	CPUs, UsedCPU                float64
	Memory, UsedMemory, InFlight int64
}

type PoolStats struct {
	Counts                                       map[NodeState]int
	Capacity                                     map[NodeState]int
	CPUs, UsedCPU, MeasuredCPU                   float64
	Memory, UsedMemory, MeasuredMemory, InFlight int64
	Measured                                     int
}

func (p *PoolStats) add(n NodeStats) {
	if p.Counts == nil {
		p.Counts = make(map[NodeState]int)
		p.Capacity = make(map[NodeState]int)
	}
	p.Counts[n.State]++
	p.Capacity[n.State] += n.Weight
	if n.State != NodeStateReady {
		return
	}
	p.CPUs += n.CPUs
	p.Memory += n.Memory
	if n.LastSample.IsZero() {
		return
	}
	p.Measured++
	p.MeasuredCPU += n.CPUs
	p.MeasuredMemory += n.Memory
	p.UsedCPU += n.UsedCPU
	p.UsedMemory += n.UsedMemory
	p.InFlight += n.InFlight
}

// External registrations may advertise arbitrary flavor names. Bound retained
// statistics to the catalog plus one group for unrecognized flavors.
func (c *Controller) flavorKey(name string) string {
	for _, f := range c.cfg.Flavors {
		if name == f.Name {
			return name
		}
	}
	return "<unknown>"
}

func (c *Controller) recordStage(stage string, start time.Time, err error) {
	elapsed := time.Since(start)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			stage += "_timeout"
		}
		c.metrics.Failure(stage)
		return
	}
	c.metrics.Record(stage, elapsed)
}

// Stats returns a thread-safe snapshot of the controller's live pool state and action counters.
func (c *Controller) Stats() ControllerStats {
	c.mu.Lock()
	ready, prov, drain, standby := c.countsLocked()
	avgCPU, avgMem := c.weightedUtilizationLocked()

	now := time.Now()
	s := ControllerStats{
		ReadyNodes:        ready,
		ProvisioningNodes: prov,
		DrainingNodes:     drain,
		StandbyNodes:      standby,
		RemainingQuota:    c.remainingQuotaLocked(),
		MinNodes:          c.cfg.MinNodes,
		MaxNodes:          c.cfg.MaxNodes,
		AvgCPUUtil:        avgCPU,
		AvgMemUtil:        avgMem,
		StateVersion:      c.stateVersion,

		Snapshot:          c.metrics.Snapshot(),
		Area:              c.cfg.Area,
		RingID:            c.cfg.RingID,
		Arch:              c.cfg.Arch,
		SampledAt:         now,
		PowerMeter:        c.cfg.PowerMeterKind,
		CostMeter:         c.cfg.CostMeterKind,
		LBConfigured:      c.cfg.LBBaseURL != "",
		CanScaleOut:       c.cooldownReadyLocked(now) && c.canScaleOutLocked(),
		CanScaleIn:        c.cooldownReadyLocked(now) && c.canScaleInLocked(),
		CooldownRemaining: max(0, c.cfg.Cooldown-now.Sub(c.lastTransitionAt)),
		ReceiptLimit:      c.cfg.CommandHistoryLimit,
		Receipts:          len(c.commands),
		Nodes:             make([]NodeStats, 0, len(c.nodes)),
		ByFlavor:          make(map[string]*PoolStats),
	}
	for _, f := range c.cfg.Flavors {
		s.ByFlavor[f.Name] = new(PoolStats)
	}
	for _, batch := range c.commandBatches {
		e := batch.event
		e.Succeeded = batch.succeeded
		e.Failed = batch.failed
		s.Active = append(s.Active, e)
	}
	for id, n := range c.nodes {
		since := n.ReadyAt
		switch n.State {
		case NodeStateStandby:
			since = n.StandbyStartedAt
		case NodeStateProvisioning:
			since = n.ProvisionStartedAt
		case NodeStateDraining:
			since = n.DrainStartedAt
		}
		s.Nodes = append(s.Nodes, NodeStats{
			ID:           id,
			Flavor:       n.Flavor.Name,
			Weight:       n.Flavor.Weight,
			State:        n.State,
			Since:        since,
			LastSample:   n.LastSample,
			PollFailures: n.PollFailures,
			CPUs:         n.TotalCPUs,
			UsedCPU:      n.LastUsedCPU,
			Memory:       n.TotalMemMB,
			UsedMemory:   n.LastUsedMemMB,
			InFlight:     n.LastInFlight,
		})
	}
	c.mu.Unlock()
	for name := range s.Flavors {
		if s.ByFlavor[name] == nil {
			s.ByFlavor[name] = new(PoolStats)
		}
	}
	for _, n := range s.Nodes {
		s.Pool.add(n)
		name := c.flavorKey(n.Flavor)
		if s.ByFlavor[name] == nil {
			s.ByFlavor[name] = new(PoolStats)
		}
		s.ByFlavor[name].add(n)
	}
	sort.Slice(s.Nodes, func(i, j int) bool { return s.Nodes[i].ID < s.Nodes[j].ID })
	sort.Slice(s.Active, func(i, j int) bool { return s.Active[i].Started.Before(s.Active[j].Started) })
	o := s.Observation
	s.RecentArrivals, s.BacklogCount, s.IntervalRejections = o.Traffic.RecentArrivals, o.Traffic.BacklogCount, o.Traffic.IntervalRejections
	s.LastEnergyKWh, s.LastAllocCost = o.EnergyKWh, o.Cost
	return s
}
