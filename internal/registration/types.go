package registration

import (
	"errors"

	"github.com/serverledge-faas/serverledge/internal/node"
)

var UnavailableClientErr = errors.New("etcd client unavailable")
var IdRegistrationErr = errors.New("etcd error: could not complete the registration")

type NodeRegistration struct {
	node.NodeID
	IPAddress         string
	APIPort           int
	UDPPort           int
	Weight            int
	Flavor            string
	IsLoadBalancer    bool
	IsInfraController bool
	HoldTimeoutS      float64
	MonitoringPort    int
}
