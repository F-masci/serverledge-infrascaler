package infracontroller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/peer"
	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	icstats "github.com/serverledge-faas/serverledge/internal/stats/infracontroller"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
	"google.golang.org/protobuf/proto"
)

// ObserveRing collects a complete RingObservation for this controller's pool by combining:
// 1. Live node discovery and per-node /status CPU/memory utilization
// 2. Load Balancer per-ring traffic telemetry
// 3. Local lifecycle state
func (c *Controller) ObserveRing(ctx context.Context, req *infrascalerv1.ObserveRingRequest) (*infrascalerv1.RingObservation, error) {
	startedAt := time.Now()
	resetInterval := false
	if req != nil {
		if req.RingId != "" && req.RingId != c.cfg.RingID {
			return nil, fmt.Errorf("ring mismatch: got %q, controller manages %q", req.RingId, c.cfg.RingID)
		}
		resetInterval = req.ResetInterval
	}

	// Serialize interval boundaries separately from lifecycle transitions.
	c.observeMu.Lock()
	defer c.observeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := req.GetObservationId()
	if resetInterval && id != "" && c.lastObservation.GetQuality().GetObservationId() == id {
		return proto.Clone(c.lastObservation).(*infrascalerv1.RingObservation), nil
	}

	// Refresh known node endpoints from discovery without holding the controller mutex during I/O.
	discoveryErr := c.SyncNodes(ctx)
	if err := discoveryErr; err != nil {
		c.logger.Warn("discovery sync failed during observe", "err", err)
	}

	// Snapshot the list of READY node URLs to poll outside the lock.
	readyTargets, startVersion := c.snapshotReadyTargets()

	// Poll /status on each READY node to refresh CPU, memory, and in-flight counts.
	type nodeSample struct {
		name     string
		totalCPU float64
		usedCPU  float64
		totalMem int64
		usedMem  int64
		cpuUtil  float64
		memUtil  float64
		inFlight int64
		at       time.Time
	}
	samples := make([]nodeSample, 0, len(readyTargets))
	failed := []string{}
	for _, ref := range readyTargets {
		if ref.APIURL == "" {
			failed = append(failed, ref.NodeName)
			continue
		}
		info, err := peer.FetchWorkerStatus(ctx, c.httpClient, ref.APIURL)
		if err != nil {
			failed = append(failed, ref.NodeName)
			c.logger.Warn("failed to poll node /status", "node", ref.NodeName, "api_url", ref.APIURL, "err", err)
			continue
		}
		cpuUtil := 0.0
		if info.TotalCPU > 0 {
			cpuUtil = clamp01(info.UsedCPU / info.TotalCPU)
		}
		var usedMem int64
		memUtil := 0.0
		if info.TotalMemory > 0 {
			usedMem = max(0, info.TotalMemory-info.AvailableMemory)
			memUtil = clamp01(float64(usedMem) / float64(info.TotalMemory))
		}
		samples = append(samples, nodeSample{
			name:     ref.NodeName,
			totalCPU: info.TotalCPU,
			usedCPU:  info.UsedCPU,
			totalMem: info.TotalMemory,
			usedMem:  usedMem,
			cpuUtil:  cpuUtil,
			memUtil:  memUtil,
			inFlight: info.InFlightRequests,
			at:       time.Now(),
		})
	}

	// Fetch per-ring traffic telemetry from the Load Balancer (if configured).
	lbOK := false
	var lbSnap lbtelemetry.RingTelemetrySnapshot
	if c.cfg.LBBaseURL != "" {
		fetched, err := c.fetchLBTelemetry(ctx, resetInterval)
		if err != nil {
			c.logger.Warn("failed to fetch LB telemetry", "lb_url", c.cfg.LBBaseURL, "err", err)
		} else {
			lbOK = true
			lbSnap = fetched
		}
	}

	now := time.Now()
	c.mu.Lock()

	// Snapshot prior node samples before updating utilization so model-based meters
	// integrate the ending interval using the prior load and lifecycle states.
	powerSamples := c.snapshotPowerSamplesLocked()
	costSamples := c.snapshotCostSamplesLocked()

	// Apply freshly polled per-node metrics and store latest LB telemetry for FlavorSelector.
	c.lastTelemetry = lbSnap
	for _, id := range failed {
		if n := c.nodes[id]; n != nil {
			n.PollFailures++
		}
	}
	for _, s := range samples {
		if n, ok := c.nodes[s.name]; ok {
			if s.totalCPU > 0 {
				n.TotalCPUs = s.totalCPU
				n.LastUsedCPU = s.usedCPU
			}
			if s.totalMem > 0 {
				n.TotalMemMB = s.totalMem
				n.LastUsedMemMB = s.usedMem
			}
			n.LastCPUUtil = s.cpuUtil
			n.LastMemUtil = s.memUtil
			n.LastSample = s.at
			n.LastInFlight = s.inFlight
		}
	}

	readyCount, provisioningCount, drainingCount, standbyCount := c.countsLocked()
	avgCPU, avgMem := c.weightedUtilizationLocked()

	remainingQuota := c.remainingQuotaLocked()
	canScaleOut := c.canScaleOutLocked()
	canScaleIn := c.canScaleInLocked()
	cooldownReady := c.cooldownReadyLocked(now)
	stateVersion := c.stateVersion
	maxOut, maxIn, pending := c.batchLimitsLocked(readyCount, remainingQuota)
	if !cooldownReady {
		maxOut, maxIn = 0, 0
	}
	c.mu.Unlock()

	// Delegate per-node electrical energy and monetary cost reading/integration outside the lock
	// so hardware/network meters (RAPL, Kepler, billing APIs) never block controller transitions.
	energyKWh, err := c.powerTracker.IntervalEnergyKWh(ctx, now, powerSamples, resetInterval)
	if err != nil {
		c.logger.Warn("failed to read interval energy from PowerTracker", "err", err)
		energyKWh = 0
	}
	energyOK := err == nil
	allocCost, err := c.costTracker.IntervalCost(ctx, now, costSamples, resetInterval)
	if err != nil {
		c.logger.Warn("failed to read interval cost from CostTracker", "err", err)
		allocCost = 0
	}

	c.mu.Lock()
	c.metrics.Observe(icstats.Observation{
		At:           now,
		Duration:     time.Since(startedAt),
		Reset:        resetInterval,
		DiscoveryOK:  discoveryErr == nil,
		LBAvailable:  lbOK,
		EnergyOK:     energyOK,
		CostOK:       err == nil,
		Expected:     len(readyTargets),
		Sampled:      len(samples),
		Traffic:      lbSnap,
		EnergyKWh:    energyKWh,
		Cost:         allocCost,
		StateVersion: stateVersion,
		CPU:          avgCPU,
		Memory:       avgMem,
	})
	c.mu.Unlock()

	c.logger.Debug("observe ring completed",
		"reset", resetInterval,
		"ready", readyCount,
		"provisioning", provisioningCount,
		"draining", drainingCount,
		"standby", standbyCount,
		"cpu_util", fmt.Sprintf("%.2f", avgCPU),
		"mem_util", fmt.Sprintf("%.2f", avgMem),
		"arrivals", lbSnap.RecentArrivals,
		"rejections", lbSnap.IntervalRejections,
		"energy_kwh", fmt.Sprintf("%.5f", energyKWh),
		"duration", time.Since(startedAt),
	)

	quality := &infrascalerv1.ObservationQuality{
		DiscoveryOk:           discoveryErr == nil && startVersion == stateVersion,
		TrafficConfigured:     c.cfg.LBBaseURL != "",
		TrafficOk:             lbOK,
		EnergyOk:              energyOK,
		CostOk:                err == nil,
		ExpectedWorkers:       int32(len(readyTargets)),
		SampledWorkers:        int32(len(samples)),
		ObservationId:         id,
		PreviousObservationId: c.lastObservation.GetQuality().GetObservationId(),
	}
	if !c.lastReset.IsZero() {
		quality.WindowSeconds = now.Sub(c.lastReset).Seconds()
	}
	obs := &infrascalerv1.RingObservation{
		Quality:                quality,
		RingId:                 c.cfg.RingID,
		TimestampS:             float64(now.UnixNano()) / 1e9,
		StateVersion:           stateVersion,
		RecentArrivals:         lbSnap.RecentArrivals,
		BacklogCount:           lbSnap.BacklogCount,
		IntervalResponseTimeS:  lbSnap.IntervalResponseTimeS,
		IntervalRejections:     lbSnap.IntervalRejections,
		IntervalColdStartRate:  clamp01(lbSnap.IntervalColdStartRate),
		MabSelectedShare:       clamp01(lbSnap.MABSelectedShare),
		MabFallbackRate:        clamp01(lbSnap.MABFallbackRate),
		MabFallbackInRate:      clamp01(lbSnap.MABFallbackInRate),
		CpuUtilization:         avgCPU,
		MemoryUtilization:      avgMem,
		ReadyNodes:             int32(readyCount),
		ProvisioningNodes:      int32(provisioningCount),
		DrainingNodes:          int32(drainingCount),
		StandbyNodes:           int32(standbyCount),
		RemainingQuota:         int32(remainingQuota),
		MinNodes:               int32(c.cfg.MinNodes),
		MaxNodes:               int32(c.cfg.MaxNodes),
		IntervalEnergyKwh:      energyKWh,
		IntervalAllocationCost: allocCost,
		CanScaleOut:            canScaleOut && cooldownReady,
		CanScaleIn:             canScaleIn && cooldownReady,
		PendingOperations:      int32(pending),
		MaxScaleOutCount:       proto.Int32(int32(maxOut)),
		MaxScaleInCount:        proto.Int32(int32(maxIn)),
	}
	if lbSnap.Zone != nil {
		obs.LbInstanceId = lbSnap.Zone.InstanceID
		obs.UnassignedRejectionsTotal = lbSnap.Zone.UnassignedRejections
	}
	if resetInterval {
		c.lastReset = now
		c.lastObservation = proto.Clone(obs).(*infrascalerv1.RingObservation)
	}
	return obs, nil
}

// snapshotReadyTargets returns a copy of NodeRefs for all nodes currently in READY state.
func (c *Controller) snapshotReadyTargets() ([]provider.NodeRef, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	targets := make([]provider.NodeRef, 0, len(c.nodes))
	for _, n := range c.nodes {
		if n.State == NodeStateReady {
			targets = append(targets, n.Ref)
		}
	}
	return targets, c.stateVersion
}

// fetchLBTelemetry calls GET <LBBaseURL>/telemetry/rings/<ringID>?reset=<reset> on the Load Balancer.
func (c *Controller) fetchLBTelemetry(ctx context.Context, reset bool) (lbtelemetry.RingTelemetrySnapshot, error) {
	base := strings.TrimRight(c.cfg.LBBaseURL, "/")
	endpoint := fmt.Sprintf("%s/telemetry/rings/%s?reset=%t", base, url.PathEscape(c.cfg.RingID), reset)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return lbtelemetry.RingTelemetrySnapshot{}, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return lbtelemetry.RingTelemetrySnapshot{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return lbtelemetry.RingTelemetrySnapshot{}, fmt.Errorf("LB telemetry returned status %d", resp.StatusCode)
	}
	var snap lbtelemetry.RingTelemetrySnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return lbtelemetry.RingTelemetrySnapshot{}, err
	}
	return snap, nil
}

// batchLimitsLocked converts weighted capacity into physical action limits.
// Removing the lightest nodes first gives an upper bound independent of the selector.
func (c *Controller) batchLimitsLocked(ready, quota int) (out, in, pending int) {
	out = quota / c.cfg.Flavors[0].Weight
	weights := make([]int, 0, len(c.nodes))
	for _, n := range c.nodes {
		switch n.State {
		case NodeStateReady:
			weights = append(weights, n.Flavor.Weight)
		case NodeStateStandby:
			if c.standbyProvider != nil {
				out++
			}
		case NodeStateProvisioning, NodeStateDraining:
			pending++
		}
	}
	sort.Ints(weights)
	for _, w := range weights {
		ready -= w
		if ready < c.cfg.MinNodes {
			break
		}
		in++
	}
	return out, in, pending
}
