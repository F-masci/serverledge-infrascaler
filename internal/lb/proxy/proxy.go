package proxy

import (
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

// Register tracks only proxied traffic. Monitoring and control routes
// bypass both the balancer and its request counters.
func Register(e *echo.Echo, balancer middleware.ProxyBalancer, isAware bool, skip middleware.Skipper) {
	proxyConfig := middleware.ProxyConfig{Balancer: balancer, ModifyResponse: modifyResponse(isAware)}
	forward := middleware.ProxyWithConfig(proxyConfig)
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		tracked := proxyErrorMiddleware(forward(next))
		return func(c echo.Context) error {
			if skip != nil && skip(c) {
				return next(c)
			}
			return tracked(c)
		}
	})
}
