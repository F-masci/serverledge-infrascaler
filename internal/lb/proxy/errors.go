package proxy

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

type invocationKey struct{}

const proxyErrorStatusKey = "serverledge.proxy_error_status"
const proxyErrorMessageKey = "serverledge.proxy_error_message"

func setProxyError(c echo.Context, status int, message string) {
	c.Set(proxyErrorStatusKey, status)
	c.Set(proxyErrorMessageKey, message)
}

// SetNoTargets marks an empty pool before Echo tries to dereference a nil target.
func SetNoTargets(c echo.Context) {
	setProxyError(c, http.StatusServiceUnavailable, "No available worker")
}

func SetHardwareNotSupported(c echo.Context, functionName string) {
	message := "Hardware not supported"
	if functionName != "" {
		message = fmt.Sprintf("Hardware not supported for function '%s'", functionName)
	}

	setProxyError(c, http.StatusTooManyRequests, message)
}

// proxyErrorMiddleware translates routing refusals into HTTP responses.
// Recovery runs before accounting so each invocation has a final status.
func proxyErrorMiddleware(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) (err error) {
		var request *invocation
		if IsInvoke(c.Request()) {
			request = &invocation{started: time.Now()}
			// The reverse proxy propagates this context to ModifyResponse.
			req := c.Request()
			c.SetRequest(req.WithContext(context.WithValue(req.Context(), invocationKey{}, request)))
			lbstats.Counters.InvokeRequests.Add(1)
			lbstats.Counters.Pending.Add(1)
		} else {
			lbstats.Counters.NonInvokeRequests.Add(1)
		}
		panicked := false

		// Finalize per-ring request telemetry after panic recovery and proxy completion
		// so in-flight counts never leak and rejection status codes are observed accurately.
		defer func() {
			if request == nil {
				return
			}
			finishInvocation(c, request, panicked, err)
			if request.forwarded {
				status := c.Response().Status
				rejected := panicked || err != nil ||
					status == http.StatusTooManyRequests ||
					status == http.StatusServiceUnavailable ||
					status >= http.StatusBadGateway
				lbstats.RingTelemetry.FinishRequest(request.handle, rejected)
			}
		}()

		// Only recover a routing refusal that has an explicit status.
		defer func() {
			if recovered := recover(); recovered != nil {
				panicked = true
				status, ok := c.Get(proxyErrorStatusKey).(int)
				if !ok {
					// No proxy error was set: this is an unexpected panic, re-propagate it.
					panic(recovered)
				}

				// The response may have already been partially sent to the client
				// (headers already flushed). In that case we cannot overwrite it,
				// so we silently discard the error to avoid a double-write panic.
				if c.Response().Committed {
					err = nil
					return
				}

				// Write the structured error response using the status stored in the context.
				err = writeProxyError(c, status)
			}
		}()

		defer func() {
			reqID := c.Request().Header.Get("Serverledge-MAB-Request-ID")
			mab.CancelDecision(reqID, "proxy_completed_without_claimed_feedback")
		}()

		// Execute the proxy middleware chain, which internally calls Next() to select
		// a target node and forwards the request to it.
		err = next(c)

		// After the proxy has executed, check whether Next() stored a proxy error
		// in the context. This happens when no compatible node was found.
		status, ok := c.Get(proxyErrorStatusKey).(int)
		if !ok {
			// No proxy error was set: the request was handled normally, return as-is.
			return err
		}

		// Same committed check as in the deferred recovery: if Echo has already sent
		// the response headers to the client, we cannot overwrite the status code.
		if c.Response().Committed {
			return err
		}

		// Overwrite the default proxy response (502) with the structured error response
		// containing the status code and message set by Next().
		return writeProxyError(c, status)
	}
}

func writeProxyError(c echo.Context, status int) error {
	message, _ := c.Get(proxyErrorMessageKey).(string)
	if message == "" {
		message = http.StatusText(status)
	}

	return c.JSON(status, map[string]interface{}{
		"Success": false,
		"Error":   message,
	})
}
