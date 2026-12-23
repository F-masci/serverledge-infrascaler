package scheduling

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// scheduledRequest represents a Request within the scheduling subsystem
type scheduledRequest struct {
	*function.Request
	*function.ExecutionReport
	dispatchedAt time.Time
	timing       worker.LocalTiming
}

type completionNotification struct {
	funcName string
	report   function.ExecutionReport
}
