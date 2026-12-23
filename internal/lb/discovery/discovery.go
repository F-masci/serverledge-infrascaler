package discovery

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

func Targets(region string) ([]*middleware.ProxyTarget, error) {
	cloudNodes, err := registration.GetNodesInArea(region, false, 0)
	if err != nil {
		return nil, err
	}

	targets := make([]*middleware.ProxyTarget, 0, len(cloudNodes))
	for _, target := range cloudNodes {
		logging.L().Debug("discovered worker target", "node", target.Key, "url", target.APIUrl())
		// TODO: etcd should NOT contain URLs, but only host and port...
		parsedUrl, err := url.Parse(target.APIUrl())
		if err != nil {
			return nil, err
		}
		machineTag := target.MachineTag
		if machineTag == "" {
			machineTag = target.Arch
		}

		targetMeta := echo.Map{
			"arch":        target.Arch,
			"machine_tag": machineTag,
			"weight":      target.Weight,
		}

		targets = append(targets, &middleware.ProxyTarget{
			Name: target.Key,
			URL:  parsedUrl,
			Meta: targetMeta},
		)
	}

	logging.L().Debug("fetched targets from etcd", "count", len(targets))

	return targets, nil
}

// syncWakeableRings registers all per-ring Infra Controllers discovered in etcd with the
// LB's WakeOnDemandHolder so 0-node rings trigger scaling exclusively on their Infra Controller.
func syncWakeableRings(balancer middleware.ProxyBalancer, region string) {
	glb, ok := balancer.(interface {
		RegisterWakeRing(string, string, time.Duration, wake.RingWaker)
	})
	if !ok {
		return
	}

	ics, err := registration.GetInfraControllersInArea(region)
	if err != nil {
		logging.L().Warn("failed to discover infra controllers", "err", err)
		return
	}

	for ringID, ic := range ics {
		addr := fmt.Sprintf("%s:%d", ic.IPAddress, ic.APIPort)
		ringTimeout := time.Duration(ic.HoldTimeoutS * float64(time.Second))
		glb.RegisterWakeRing(ringID, ic.Arch, ringTimeout, wake.NewGRPCWaker(addr))
	}
}

// Watch keeps the load balancer's target list synchronized with etcd in
// a single goroutine (avoiding concurrent writes to currentTargets). It combines
// immediate membership reconciliation driven by etcd watch events with a periodic
// full refresh that also updates cached CPU/memory metrics for retained nodes.
func Watch(ctx context.Context, balancer middleware.ProxyBalancer, region string, currentTargets []*middleware.ProxyTarget) {
	sleepTime := config.GetInt(config.LB_REFRESH_INTERVAL, 30)
	if sleepTime <= 0 {
		sleepTime = 30
	}
	ticker := time.NewTicker(time.Duration(sleepTime) * time.Second)
	defer ticker.Stop()

	watchEvents, err := registration.WatchAreaNodes(ctx, region)
	if err != nil {
		logging.L().Warn("cannot start etcd node watch; falling back to periodic polling", "area", region, "err", err)
	}
	icWatchEvents, err := registration.WatchInfraControllers(ctx, region)
	if err != nil {
		logging.L().Warn("cannot start etcd infra-controller watch", "area", region, "err", err)
	}
	syncWakeableRings(balancer, region)

	for {
		select {
		case <-ctx.Done():
			// Proxy is shutting down; stop the background reconciliation loop cleanly.
			return
		case _, ok := <-icWatchEvents:
			// Event-driven discovery when an Infra Controller registers or restarts in etcd.
			if !ok {
				icWatchEvents = nil
				continue
			}
			logging.L().Debug("infra controller membership change detected via etcd watch")
			syncWakeableRings(balancer, region)
		case _, ok := <-watchEvents:
			// Immediate membership change (node join/leave/metadata change) from etcd watch.
			if !ok {
				// Watch channel closed; disable this branch and keep periodic polling active.
				watchEvents = nil
				continue
			}
			logging.L().Debug("node membership change detected via etcd watch")
			targets, err := Targets(region)
			if err != nil {
				logging.L().Warn("cannot update targets after watch event", "err", err)
				continue
			}
			// Reconcile membership immediately without re-polling /status on unchanged targets.
			reconcileTargets(balancer, currentTargets, targets, false)
			currentTargets = targets
		case <-ticker.C:
			// Periodic safety-net reconciliation and /status refresh for retained targets.
			logging.L().Debug("running periodic targets refresh")
			targets, err := Targets(region)
			if err != nil {
				logging.L().Warn("cannot update targets", "err", err)
				continue // otherwise we update everything with a nil target array, removing all targets from the LB list!
			}
			reconcileTargets(balancer, currentTargets, targets, true)
			currentTargets = targets
		}
	}
}
