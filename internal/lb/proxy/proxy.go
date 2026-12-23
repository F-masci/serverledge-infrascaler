package proxy

import (
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

func Register(e *echo.Echo, balancer middleware.ProxyBalancer, isAware bool, skip middleware.Skipper) {
	// Custom ProxyConfig to process custom headers and update available memory of each targets after they
	// executed a function.
	// These headers are set after the execution of the function on the target node, so the free memory already
	// includes the memory freed by the function, once it's executed.
	proxyConfig := middleware.ProxyConfig{
		Balancer: balancer,

		// We use ModifyResponse to process these headers
		ModifyResponse: modifyResponse(isAware),
	}
	// This is where the custom proxy is configured, so that when no supported architectures are found,
	// the system does not panic but instead returns an HTTP response with status code 429 – Too Many Requests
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
