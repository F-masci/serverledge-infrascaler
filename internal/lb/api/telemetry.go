package api

import (
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

const (
	TelemetryRingsPath  = "/telemetry/rings"
	TelemetryRingByID   = "/telemetry/rings/:ring"
	telemetryPathPrefix = "/telemetry/"
)

func telemetryProxySkipper(c echo.Context) bool {
	if c == nil {
		return false
	}
	return strings.HasPrefix(c.Request().URL.Path, telemetryPathPrefix)
}

// RegisterTelemetryRoutes mounts the LB ring telemetry snapshot endpoints.
func RegisterTelemetryRoutes(e *echo.Echo) {
	if e == nil {
		return
	}
	e.GET(TelemetryRingsPath, handleGetAllRingTelemetry)
	e.GET(TelemetryRingByID, handleGetRingTelemetry)
}

func parseResetQueryParam(c echo.Context) bool {
	val := strings.TrimSpace(c.QueryParam("reset"))
	return val == "true" || val == "1"
}

func handleGetAllRingTelemetry(c echo.Context) error {
	reset := parseResetQueryParam(c)
	return c.JSON(http.StatusOK, lbstats.RingTelemetry.SnapshotAll(reset))
}

func handleGetRingTelemetry(c echo.Context) error {
	ringID := strings.TrimSpace(c.Param("ring"))
	if ringID == "" {
		return c.String(http.StatusBadRequest, "ring parameter is required")
	}
	reset := parseResetQueryParam(c)
	return c.JSON(http.StatusOK, lbstats.RingTelemetry.SnapshotRing(ringID, reset))
}
