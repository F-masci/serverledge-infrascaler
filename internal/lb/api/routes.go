package api

import (
	"github.com/labstack/echo/v4"

	"github.com/serverledge-faas/serverledge/internal/lb/api/monitoring"
	"github.com/serverledge-faas/serverledge/internal/lb/routing"
)

// RegisterRoutes mounts the local handlers before proxy middleware is installed.
func RegisterRoutes(e *echo.Echo, balancer routing.Balancer, region string, aware bool) {
	e.GET(monitoring.Path, monitoring.Handler(balancer, region, aware))
	RegisterTelemetryRoutes(e)
	RegisterTransferControlRoutes(e)
}

// IsLocalRoute also excludes disabled control endpoints from forwarding.
func IsLocalRoute(c echo.Context) bool {
	return (c != nil && c.Request().URL.Path == monitoring.Path) || transferControlProxySkipper(c) || telemetryProxySkipper(c)
}
