package scheduling

import (
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// scheduledRequest represents a Request within the scheduling subsystem
type scheduledRequest struct {
	*function.Request
	*function.ExecutionReport
	decisionChannel chan schedDecision
	queuedAt        time.Time
	dispatchedAt    time.Time
	timing          worker.LocalTiming
}

type completionNotification struct {
	funcName string
	report   function.ExecutionReport
}

// schedDecision wraps a action made by the scheduler.
// Possible decisions are 1) drop, 2) execute locally or 3) execute on a remote
// Node (offloading).
type schedDecision struct {
	action     action
	reason     worker.DropReason
	cont       *container.Container
	remoteHost string
	useWarm    bool
}

type action int64

const (
	DROP        action = 0
	EXEC_LOCAL  action = 1
	EXEC_REMOTE action = 2
)
