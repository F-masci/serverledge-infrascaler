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

func OffloadingState(coordinates *vivaldi.Client) Offloading {
	status := Offloading{AcceptsOffload: config.CanAcceptOffload()}
	// VivaldiClient is only initialized by registration.StartMonitoring().
	// Guard against nil to avoid a nil-pointer panic if /status is queried
	// before monitoring starts or in isolated unit tests (falling back to
	// the zero-value coordinate).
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
