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
	attempt   lbstats.Attempt
	result    lbstats.Result
	timing    lbstats.Timing
	window    *lbstats.TimingWindow
	handle    lbstats.RingRequestHandle
	penalty   float64
	forwarded bool
}

func IsInvoke(req *http.Request) bool {
	return strings.HasPrefix(req.URL.Path, "/invoke/")
}

// Begin attaches the live counters only when a proxy will finalize the request.
func Begin(c echo.Context, registry *lbstats.Registry, name string) *lbstats.Attempt {
	request, ok := c.Request().Context().Value(invocationKey{}).(*invocation)
	if !ok {
		return nil
	}
	request.attempt = registry.Begin(name)
	return &request.attempt
}

// Hold starts the backlog clock before the selected ring wakes up.
func Hold(c echo.Context, tag string) {
	if request, ok := c.Request().Context().Value(invocationKey{}).(*invocation); ok {
		request.handle = lbstats.RingTelemetry.StartRequest(tag)
	}
}

// Forward marks the handoff to Echo, including attempts that fail before
// receiving a worker response. A missing tag must not hide a global attempt.
func Forward(c echo.Context, tag, ring, target string, wakeWait time.Duration) {
	request, ok := c.Request().Context().Value(invocationKey{}).(*invocation)
	if !ok {
		return
	} // Standalone routing decisions have no proxy completion.
	request.timing.WakeWait = wakeWait
	now := time.Now()
	request.timing.Routing = now.Sub(request.started) - wakeWait
	request.attempt.Forward(ring, target, now)
	if request.handle.SeqID == 0 {
		request.handle = lbstats.RingTelemetry.StartRequest(tag)
	} else if request.handle.RingID != tag {
		request.handle = lbstats.RingTelemetry.Transfer(request.handle, tag)
	}
	request.forwarded = true
	lbstats.Counters.Forwarded.Add(1)
	lbstats.Counters.InFlight.Add(1)
}

// Echo writes uncommitted errors after the middleware unwinds. Use its HTTP
// error code here instead of counting the response's initial 200.
func finishInvocation(c echo.Context, request *invocation, panicked bool, err error) {
	now := time.Now()
	request.timing.Response = now.Sub(request.started)
	forwarded := request.forwarded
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
		request.result = lbstats.Cancelled
	} else if !forwarded {
		if status >= 400 && status < 500 && status != http.StatusTooManyRequests {
			request.result = lbstats.Other
		} else {
			request.result = lbstats.Rejected
		}
	} else {
		switch {
		case err != nil || panicked:
			request.result = lbstats.Failed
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
			request.result = lbstats.Rejected
		case status >= 500:
			counts.WorkerErrors.Add(1)
			request.result = lbstats.Failed
		case status >= 400:
			request.result = lbstats.Failed
		case request.window != nil:
			request.window.Record(request.timing)
		default:
			request.result = lbstats.Other
		}
	}
	// A client error or cancellation closes the backlog without charging the scaler.
	result := request.result
	if result == lbstats.Failed && status < 500 && err == nil && !panicked {
		result = lbstats.Other
	}
	lbstats.RingTelemetry.FinishRequest(request.handle, result, request.penalty)
	request.attempt.Finish(request.timing, request.result, status, now)
}
