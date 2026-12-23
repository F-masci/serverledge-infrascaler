package infracontroller

import (
	"context"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// SyncNodes discovers worker nodes registered in etcd for this ring,
// imports new ones into the controller's state machine as READY, and prunes READY nodes
// that are no longer registered in etcd (e.g. externally terminated or lease-expired).
func (c *Controller) SyncNodes(_ context.Context) error {
	discovered, err := c.listRingNodesFromEtcd()
	if err != nil {
		return err
	}

	discoveredSet := make(map[string]struct{}, len(discovered))
	for _, n := range discovered {
		discoveredSet[n.Key] = struct{}{}
	}

	type retiredNode struct {
		pSample power.NodeSample
		cSample cost.NodeSample
	}

	now := time.Now()
	c.mu.Lock()

	c.advanceMetersLocked(now)
	changed := false
	imported := 0
	removed := 0
	var retired []retiredNode

	for _, n := range discovered {
		apiURL := n.APIUrl()
		if existing, ok := c.nodes[n.Key]; ok {
			// Refresh endpoint URL if it changed while keeping the tracked lifecycle state.
			if apiURL != "" && existing.Ref.APIURL != apiURL {
				c.logger.Debug("refreshed node endpoint from etcd", "node", n.Key, "api_url", apiURL)
				existing.Ref.APIURL = apiURL
			}
			continue
		}
		flavor := c.matchFlavor(n.Flavor, n.Weight)
		c.nodes[n.Key] = &managedNode{
			Ref: provider.NodeRef{
				NodeName: n.Key,
				APIURL:   apiURL,
			},
			Flavor:     flavor,
			State:      NodeStateReady,
			ReadyAt:    now,
			TotalCPUs:  flavor.CPUs,
			TotalMemMB: flavor.MemoryMB,
		}
		c.registerFlavorMetersLocked(n.Key, flavor)
		changed = true
		imported++
		c.logger.Info("discovered existing node from etcd",
			"node", n.Key,
			"api_url", apiURL,
			"flavor", flavor.Name,
			"cpus", flavor.CPUs,
			"memory_mb", flavor.MemoryMB,
		)
	}

	// Prune READY nodes that disappeared from etcd (external shutdown, crash, or expired lease).
	// Nodes in PROVISIONING, DRAINING, or STANDBY are legitimately absent from etcd and are preserved.
	for key, n := range c.nodes {
		if n.State != NodeStateReady {
			continue
		}
		if _, stillPresent := discoveredSet[key]; stillPresent {
			continue
		}
		pSample, cSample, hadNode := c.nodeSamplesLocked(key)
		delete(c.nodes, key)
		if hadNode {
			retired = append(retired, retiredNode{pSample: pSample, cSample: cSample})
		}
		changed = true
		removed++
		c.logger.Info("node disappeared from etcd; removed from ring", "node", key)
	}

	if changed {
		c.stateVersion++
	} else {
		c.logger.Debug("etcd discovery sync checked", "discovered", len(discovered), "imported", imported, "removed", removed)
	}
	c.mu.Unlock()

	for _, r := range retired {
		c.powerTracker.RetireNode(c.bgCtx, now, r.pSample)
		c.costTracker.RetireNode(c.bgCtx, now, r.cSample)
	}
	return nil
}

// StartEtcdWatch launches a background goroutine watching worker node PUT/DELETE events
// in etcd for this controller's area and immediately reconciling membership via SyncNodes.
func (c *Controller) StartEtcdWatch() {
	watchEvents, err := registration.WatchAreaNodes(c.bgCtx, c.cfg.Area)
	if err != nil {
		c.logger.Warn("cannot start etcd node watch; membership will sync on ObserveRing", "err", err)
		return
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.bgCtx.Done():
				return
			case _, ok := <-watchEvents:
				if !ok {
					return
				}
				c.logger.Debug("node membership change detected via etcd watch")
				if err := c.SyncNodes(c.bgCtx); err != nil {
					c.logger.Warn("etcd sync after watch event failed", "err", err)
				}
			}
		}
	}()
}

// listRingNodesFromEtcd queries etcd for all worker nodes registered in c.cfg.Area
// and returns those belonging to c.cfg.RingID (matched by MachineTag, falling back to Arch).
func (c *Controller) listRingNodesFromEtcd() ([]registration.NodeRegistration, error) {
	nodes, err := registration.GetNodesInArea(c.cfg.Area, true, 0)
	if err != nil {
		return nil, err
	}

	matched := make([]registration.NodeRegistration, 0, len(nodes))
	for _, n := range nodes {
		tag := n.MachineTag
		if tag == "" {
			tag = n.Arch
		}
		if tag == c.cfg.RingID {
			matched = append(matched, n)
		}
	}
	return matched, nil
}
