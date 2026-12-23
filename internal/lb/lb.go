package lb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/config"
	lbapi "github.com/serverledge-faas/serverledge/internal/lb/api"
	"github.com/serverledge-faas/serverledge/internal/lb/discovery"
	"github.com/serverledge-faas/serverledge/internal/lb/proxy"
	"github.com/serverledge-faas/serverledge/internal/lb/routing"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

func StartReverseProxy(e *echo.Echo, region string) {
	targets, err := discovery.Targets(region)
	if err != nil {
		logging.L().Error("cannot connect to registry to retrieve targets", "err", err)
		os.Exit(2)
	}

	logging.L().Info("initializing reverse proxy", "targets", len(targets))
	balancer, isAware := routing.New(targets)
	setActiveBalancer(balancer)
	// Mount LB administrative telemetry routes before starting the proxy middleware.
	lbapi.RegisterRoutes(e, balancer, region, isAware)
	proxy.Register(e, balancer, isAware, lbapi.IsLocalRoute)

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	if e.Server != nil {
		e.Server.RegisterOnShutdown(cancelWatch)
	}
	go discovery.Watch(watchCtx, balancer, region, targets)

	portNumber := config.GetInt(config.API_PORT, 1323)
	addr := fmt.Sprintf(":%d", portNumber)
	logging.L().Info("serving HTTP proxy", "addr", addr, "area", region)
	if err := e.Start(addr); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logging.L().Error("HTTP proxy server error", "addr", addr, "err", err)
		os.Exit(1)
	}
}
