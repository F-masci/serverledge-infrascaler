package api

import "github.com/labstack/echo/v4"

// RegisterRoutes mounts the local handlers before proxy middleware is installed.
func RegisterRoutes(e *echo.Echo) {
	RegisterTelemetryRoutes(e)
	RegisterTransferControlRoutes(e)
}

// IsLocalRoute also excludes disabled control endpoints from forwarding.
func IsLocalRoute(c echo.Context) bool {
	return transferControlProxySkipper(c) || telemetryProxySkipper(c)
}
