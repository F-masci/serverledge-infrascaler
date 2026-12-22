package peer

import (
	"github.com/hexablock/vivaldi"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type WorkerStatus struct {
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

// LocalWorkerStatus builds the shared status payload without sampling host load.
func LocalWorkerStatus() WorkerStatus {
	r, warm := node.StatusSnapshot()
	draining, active := node.AdmissionState()
	offloading := worker.OffloadingState(VivaldiClient)
	return WorkerStatus{
		AvailableWarmContainers: warm,
		TotalMemory:             r.TotalMemMB,
		AvailableMemory:         r.AvailableMemory(),
		FreeMemory:              r.FreeMemory(),
		TotalCPU:                r.TotalCPUs,
		UsedCPU:                 r.UsedCPUs,
		Coordinates:             offloading.Coordinates,
		AcceptsOffload:          offloading.AcceptsOffload,
		Draining:                draining,
		InFlightRequests:        active,
	}
}
