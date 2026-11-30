package registration

import (
	"fmt"
	"path"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/config"
)

const (
	registryBaseDirectory            = "registry"
	registryLoadBalancerDirectory    = "__lb"
	registryInfraControllerDirectory = "__ic"
)

// registrationTarget describes how a Serverledge component (worker node, load balancer,
// or infra controller) populates its NodeRegistration fields and builds its etcd key.
type registrationTarget interface {
	// configure populates component-specific ports and role flags on reg.
	configure(reg *NodeRegistration)
	// etcdKey returns the etcd key under which reg is published.
	etcdKey(reg *NodeRegistration) string
}

// workerRegistrationTarget registers a standard Serverledge execution node.
type workerRegistrationTarget struct{}

// configure sets the HTTP API and UDP status ports for a worker node.
func (workerRegistrationTarget) configure(reg *NodeRegistration) {
	reg.APIPort = config.GetInt(config.API_PORT, 1323)
	reg.UDPPort = config.GetInt(config.LISTEN_UDP_PORT, 9876)
}

// etcdKey returns registry/<area>/<tag>/<key> for a worker node.
func (workerRegistrationTarget) etcdKey(reg *NodeRegistration) string {
	return fmt.Sprintf("%s/%s/%s/%s", registryBaseDirectory, reg.Area, reg.routingTag(), reg.Key)
}

// loadBalancerRegistrationTarget registers a Load Balancer under __lb.
type loadBalancerRegistrationTarget struct{}

// configure marks reg as a load balancer and sets its HTTP/UDP ports.
func (loadBalancerRegistrationTarget) configure(reg *NodeRegistration) {
	reg.APIPort = config.GetInt(config.API_PORT, 1323)
	reg.UDPPort = config.GetInt(config.LISTEN_UDP_PORT, 9876)
	reg.IsLoadBalancer = true
}

// etcdKey returns registry/<area>/__lb/<tag>/<key> for a load balancer.
func (loadBalancerRegistrationTarget) etcdKey(reg *NodeRegistration) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s", registryBaseDirectory, reg.Area, registryLoadBalancerDirectory, reg.routingTag(), reg.Key)
}

// infraControllerRegistrationTarget registers a per-ring Infra Controller under __ic.
type infraControllerRegistrationTarget struct {
	grpcPort int
}

// configure marks reg as an infra controller advertising its gRPC listen port.
func (t infraControllerRegistrationTarget) configure(reg *NodeRegistration) {
	reg.APIPort = t.grpcPort
	reg.UDPPort = 0
	reg.IsInfraController = true
}

// etcdKey returns registry/<area>/__ic/<tag>/<key> for an infra controller.
func (infraControllerRegistrationTarget) etcdKey(reg *NodeRegistration) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s", registryBaseDirectory, reg.Area, registryInfraControllerDirectory, reg.routingTag(), reg.Key)
}

// areaEtcdKey returns the etcd key prefix for all registrations in area.
func areaEtcdKey(area string) string {
	return fmt.Sprintf("%s/%s/", registryBaseDirectory, area)
}

// isSystemComponentKey reports whether an etcd key belongs to a non-worker
// control-plane component (__lb or __ic) that must be excluded from worker discovery.
func isSystemComponentKey(baseDir, key string) bool {
	lbPrefix := path.Join(baseDir, registryLoadBalancerDirectory)
	icPrefix := path.Join(baseDir, registryInfraControllerDirectory)
	return strings.HasPrefix(key, lbPrefix) || strings.HasPrefix(key, icPrefix)
}
