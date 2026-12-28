package proxy

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/httperr"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

type invocationKey struct{}

const (
	ErrorReasonHeader     = httperr.HeaderReason
	ErrorOriginHeader     = httperr.HeaderOrigin
	ErrorOriginIDHeader   = httperr.HeaderOriginID
	ErrorOriginIPHeader   = httperr.HeaderOriginIP
	ErrorOriginAreaHeader = httperr.HeaderOriginArea
	ErrorOriginTagHeader  = httperr.HeaderOriginTag

	proxyErrorStatusKey  = "serverledge.proxy_error_status"
	proxyErrorReasonKey  = "serverledge.proxy_error_reason"
	proxyErrorMessageKey = "serverledge.proxy_error_message"
)

// ErrorReason is a stable, machine-readable reason code returned by the LB
// both in the Serverledge-Error-Reason header and in the JSON error body.
type ErrorReason = httperr.Reason

const (
	ReasonFunctionNotFound     = httperr.ReasonFunctionNotFound
	ReasonNoCapacity           = httperr.ReasonNoCapacity
	ReasonNoAvailableWorker    = httperr.ReasonNoAvailableWorker
	ReasonWakeTimeout          = httperr.ReasonWakeTimeout
	ReasonHardwareNotSupported = httperr.ReasonHardwareNotSupported
	ReasonRingUnavailable      = httperr.ReasonRingUnavailable
	ReasonInternalRoutingError = httperr.ReasonInternalRoutingError
)

// SetError records a structured proxy error on the Echo context before returning nil from Next().
func SetError(c echo.Context, status int, reason ErrorReason, message string) {
	c.Set(proxyErrorStatusKey, status)
	c.Set(proxyErrorReasonKey, reason)
	c.Set(proxyErrorMessageKey, message)
}

// SetNoTargets marks an empty pool before Echo tries to dereference a nil target.
func SetNoTargets(c echo.Context) {
	SetError(c, http.StatusServiceUnavailable, ReasonNoAvailableWorker, "No available worker")
}

// SetFunctionNotFound marks an invocation targeting a function absent from the registry.
func SetFunctionNotFound(c echo.Context, functionName string) {
	message := "Function not found"
	if functionName != "" {
		message = fmt.Sprintf("Function '%s' not found", functionName)
	}
	SetError(c, http.StatusNotFound, ReasonFunctionNotFound, message)
}

// SetNoCapacity marks a routing rejection caused by insufficient worker resources.
func SetNoCapacity(c echo.Context, functionName string) {
	message := "No worker with sufficient resources"
	if functionName != "" {
		message = fmt.Sprintf("No worker with sufficient resources for function '%s'", functionName)
	}
	SetError(c, http.StatusTooManyRequests, ReasonNoCapacity, message)
}

// SetWakeTimeout marks a scale-to-zero hold that expired before a node became ready.
func SetWakeTimeout(c echo.Context, functionName, ring string) {
	message := "Wake-on-demand timed out"
	if ring != "" {
		message = fmt.Sprintf("Wake-on-demand timed out for ring '%s'", ring)
	} else if functionName != "" {
		message = fmt.Sprintf("Wake-on-demand timed out for function '%s'", functionName)
	}
	SetError(c, http.StatusServiceUnavailable, ReasonWakeTimeout, message)
}

// SetHardwareNotSupported marks a function whose architecture/tag constraints match no known ring.
func SetHardwareNotSupported(c echo.Context, functionName string) {
	message := "Hardware not supported"
	if functionName != "" {
		message = fmt.Sprintf("Hardware not supported for function '%s'", functionName)
	}
	SetError(c, http.StatusUnprocessableEntity, ReasonHardwareNotSupported, message)
}

// SetRingUnavailable marks a function whose compatible rings currently have zero ready nodes and no wake-up.
func SetRingUnavailable(c echo.Context, functionName string) {
	message := "Compatible ring unavailable"
	if functionName != "" {
		message = fmt.Sprintf("No ready nodes in compatible rings for function '%s'", functionName)
	}
	SetError(c, http.StatusServiceUnavailable, ReasonRingUnavailable, message)
}

// SetInternalRoutingError marks an unexpected internal LB routing invariant failure.
func SetInternalRoutingError(c echo.Context, message string) {
	if message == "" {
		message = "Internal routing error"
	}
	SetError(c, http.StatusInternalServerError, ReasonInternalRoutingError, message)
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
	reason, _ := c.Get(proxyErrorReasonKey).(ErrorReason)
	return httperr.Write(c, status, httperr.OriginLB, reason, message)
}
