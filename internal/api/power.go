package api

import (
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/power"
)

// GetPowerConsumption returns the worker node's latest instantaneous power draw (W)
// and cumulative energy consumption (J / kWh).
func GetPowerConsumption(c echo.Context) error {
	meter := power.Default()
	if meter == nil {
		return c.JSON(http.StatusServiceUnavailable, map[string]any{
			"available": false,
			"error":     "power metering is disabled",
		})
	}
	reading := meter.Read(c.Request().Context())
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, reading)
}
