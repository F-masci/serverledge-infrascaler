package api

import (
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	lbtelemetry "github.com/serverledge-faas/serverledge/internal/telemetry/lb"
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
	e.GET("/telemetry/zone", func(c echo.Context) error {
		return c.JSON(http.StatusOK, zoneCounters())
	})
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
	snap := lbstats.RingTelemetry.SnapshotRing(ringID, reset)
	snap.Zone = zoneCounters()
	return c.JSON(http.StatusOK, snap)
}

func zoneCounters() *lbtelemetry.ZoneCounters {
	return &lbtelemetry.ZoneCounters{InstanceID: lbstats.InstanceID, UnassignedRejections: lbstats.RingTelemetry.UnassignedRejections.Load()}
}
