package registration

import (
	"errors"

	"github.com/hexablock/vivaldi"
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
}

type StatusInformation struct {
	AvailableWarmContainers map[string]int
	TotalMemory             int64
	AvailableMemory         int64
	FreeMemory              int64
	TotalCPU                float64
	UsedCPU                 float64
	Coordinates             vivaldi.Coordinate
	LoadAvg                 []float64
	LastUpdateTime          int64
	AcceptsOffload          bool
	Draining                bool
	InFlightRequests        int64
}
