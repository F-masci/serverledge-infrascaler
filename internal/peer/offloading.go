package peer

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

type remoteRoute struct {
	target    registration.NodeRegistration
	latencyMs float64
}

var remoteMu sync.RWMutex
var remote remoteRoute

// Refresh the route outside the lock so etcd and TCP timeouts cannot block scheduling.
func refreshRemoteRoute() {
	remoteMu.RLock()
	next := remote
	remoteMu.RUnlock()
	next.updateRemoteOffloadingTarget()
	next.updateLatencyToOffloadingTarget()
	remoteMu.Lock()
	remote = next
	remoteMu.Unlock()
}

func (r *remoteRoute) updateLatencyToOffloadingTarget() {
	if r.target.Key == "" {
		r.latencyMs = 9999.0
		return
	}

	hostAndPort := fmt.Sprintf("%s:%d", r.target.IPAddress, r.target.APIPort)
	latency, err := tcpLatency(hostAndPort)
	if err != nil {
		logging.L().Warn("failed to measure latency to remote offloading target", "target", hostAndPort, "err", err)
	} else {
		logging.L().Debug("measured latency to remote offloading target", "target", hostAndPort, "latency_ms", latency)
		r.latencyMs = max(0.1, latency)
	}
}

func tcpLatency(hostAndPort string) (float64, error) {
	start := time.Now()
	conn, err := net.DialTimeout("tcp", hostAndPort, 3*time.Second)
	if err != nil {
		return 0, err
	}
	_ = conn.Close()
	return float64(time.Since(start).Milliseconds()), nil
}

func (r *remoteRoute) updateRemoteOffloadingTarget() {
	// If there is a LB in the remote area, it is used.
	// Otherwise, a random node in the area is chosen.

	remoteArea := config.GetString(config.REGISTRY_REMOTE_AREA, "")
	if remoteArea == "" {
		logging.L().Debug("no remote area configured; vertical offloading disabled")
		r.target = registration.NodeRegistration{}
		return
	}

	lbs, err := registration.GetLBInArea(remoteArea)
	if err != nil {
		logging.L().Warn("failed to query remote area LBs", "remote_area", remoteArea, "err", err)
	}
	if err == nil && len(lbs) > 0 {
		for _, lb := range lbs {
			logging.L().Info("using remote LB as offloading target", "target", lb.NodeID.String())
			r.target = lb
			return
		}
	}

	remoteNode, err := registration.GetOneNodeInArea(remoteArea, false)
	if err == nil {
		logging.L().Info("using remote node as offloading target", "target", remoteNode.NodeID.String())
		r.target = remoteNode
	}
}

// RemoteTarget returns a consistent snapshot of the destination and its latency in milliseconds.
func RemoteTarget() (*registration.NodeRegistration, float64) {
	remoteMu.RLock()
	defer remoteMu.RUnlock()
	if remote.target.Key == "" {
		return nil, remote.latencyMs
	}
	target := remote.target
	return &target, remote.latencyMs
}
