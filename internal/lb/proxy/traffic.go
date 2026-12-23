package proxy

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

type invocation struct {
	started   time.Time
	timing    lbstats.Timing
	window    *lbstats.TimingWindow
	handle    lbstats.RingRequestHandle
	forwarded bool
}

func IsInvoke(req *http.Request) bool {
	return strings.HasPrefix(req.URL.Path, "/invoke/")
}

// Forward marks the handoff to Echo, including attempts that fail before
// receiving a worker response. A missing tag must not hide a global attempt.
func Forward(c echo.Context, tag string, wakeWait time.Duration) {
	request, ok := c.Request().Context().Value(invocationKey{}).(*invocation)
	if !ok {
		return
	} // Standalone routing decisions have no proxy completion.
	request.timing.WakeWait = wakeWait
	request.timing.Routing = time.Since(request.started) - wakeWait
	request.handle = lbstats.RingTelemetry.StartRequest(tag)
	request.forwarded = true
	lbstats.Counters.Forwarded.Add(1)
	lbstats.Counters.InFlight.Add(1)
}

// Echo writes uncommitted errors after the middleware unwinds. Use its HTTP
// error code here instead of counting the response's initial 200.
func finishInvocation(c echo.Context, forwarded, panicked bool, err error) {
	counts := &lbstats.Counters
	counts.Pending.Add(-1)
	counts.CompletedRequests.Add(1)
	if forwarded {
		counts.InFlight.Add(-1)
	}
	status := c.Response().Status
	if !c.Response().Committed {
		var he *echo.HTTPError
		switch {
		case errors.As(err, &he):
			status = he.Code
		case panicked || err != nil:
			status = http.StatusInternalServerError
		}
	}
	if class := status / 100; class > 0 && class < len(counts.HTTP) {
		counts.HTTP[class].Add(1)
	}
	if c.Request().Context().Err() != nil || (err != nil && status == middleware.StatusCodeContextCanceled) {
		counts.Cancelled.Add(1)
		return
	}
	if !forwarded {
		return
	}
	switch {
	case err != nil || panicked:
		counts.ProxyErrors.Add(1)
		var op *net.OpError
		var network net.Error
		if errors.As(err, &network) && network.Timeout() {
			counts.Timeouts.Add(1)
		} else if errors.As(err, &op) && op.Op == "dial" {
			counts.ConnectionFailures.Add(1)
		}
	case status == http.StatusTooManyRequests:
		counts.WorkerRejections.Add(1)
	case status >= 500:
		counts.WorkerErrors.Add(1)
	}
}
