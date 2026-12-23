package worker

import (
	"github.com/hexablock/vivaldi"
	"github.com/mikoim/go-loadavg"
	"github.com/serverledge-faas/serverledge/internal/config"
)

// Offloading describes the worker's availability and network position.
type Offloading struct {
	AcceptsOffload bool
	Coordinates    vivaldi.Coordinate
}

// Read the admission policy and the latest network coordinates.
func OffloadingState(coordinates *vivaldi.Client) Offloading {
	status := Offloading{AcceptsOffload: config.CanAcceptOffload()}
	// Coordinates are unavailable until peer monitoring starts.
	if coordinates != nil {
		status.Coordinates = *coordinates.GetCoordinate()
	}
	return status
}

// LoadAverage samples the host over one, five and fifteen minutes.
func LoadAverage() ([]float64, error) {
	avg, err := loadavg.Parse()
	if err != nil {
		return nil, err
	}
	return []float64{avg.LoadAverage1, avg.LoadAverage5, avg.LoadAverage10}, nil
}
