package discovery

import (
	"context"
	"time"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/peer"
)

// GetSingleTargetInfo queries GET /status on target via the shared peer.FetchWorkerStatus helper.
// FIXME: This is a temporary workaround. The retry logic should be moved into FetchNodeStatus itself,
// and the LB should not need to know about it. In addition, the retry logic should be configurable via
// a timeout or max attempts, rather than hard-coded.
func GetSingleTargetInfo(target *middleware.ProxyTarget) *peer.WorkerStatus {
	// Retry briefly so a freshly registered worker has time to finish binding its HTTP server
	// before being exposed in the hash ring and waking held scale-to-zero requests.
	for attempt := 0; attempt < 15; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		statusInfo, err := peer.FetchWorkerStatus(ctx, nil, target.URL.String())
		cancel()
		if err == nil {
			return statusInfo
		}
		if attempt < 14 {
			time.Sleep(100 * time.Millisecond)
		} else {
			logging.L().Warn("failed to poll target /status", "node", target.Name, "url", target.URL.String(), "err", err)
		}
	}
	return nil
}
