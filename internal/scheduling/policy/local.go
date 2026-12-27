package policy

import (
	"errors"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// Local implements default and localonly. New arrivals first attempt local
// warm reuse or cold creation, even when older requests are waiting. An
// incompatible architecture or container error drops immediately. Only
// insufficient resources can enter the FIFO. A disabled queue drops for
// capacity and a full queue drops with QueueFull. No request is forwarded.
//
// Each local completion retries the head of the FIFO. Warm containers are
// dispatched immediately. Cold starts reserve resources before dequeueing
// and create the container asynchronously, dropping on creation failure.
// A blocked head stops the scan until another completion. FIFO orders
// dequeueing, not completion of concurrent cold starts.
type Local struct {
	queue *circularFifoQueue
}

func (p *Local) Init() {
	queueCapacity := config.GetInt(config.SCHEDULER_QUEUE_CAPACITY, 0)
	if queueCapacity > 0 {
		logging.L().Info("configured scheduler FIFO", "capacity", queueCapacity)
		p.queue = newFIFOQueue(queueCapacity)
	} else {
		p.queue = nil
	}
}

func (p *Local) OnCompletion(_ *function.Function, _ *function.ExecutionReport) {
	p.drainQueue()
}

// Retry waiting requests after a completion or a failed asynchronous reservation.
func (p *Local) drainQueue() {
	if p.queue == nil {
		return
	}

	p.queue.Lock()
	defer p.queue.Unlock()

	tryDequeueing := true

	for !p.queue.isEmpty() && tryDequeueing {
		req := p.queue.front()

		containerID, _, err := req.acquire(true)
		if err == nil {
			p.queue.dequeue()
			logging.L().Debug("dispatched queued request", "req_id", req.Id(), "function", req.Fun.Name, "warm", true, "queue_length", p.queue.len())
			execLocally(req, containerID, true)
			continue
		}

		if errors.Is(err, node.NoWarmFoundErr) {
			if node.AcquireResourcesForNewContainer(req.Fun, false) {
				p.queue.dequeue()
				logging.L().Debug("starting queued container", "req_id", req.Id(), "function", req.Fun.Name, "warm", false, "queue_length", p.queue.len())

				// This avoids blocking the thread during the cold
				// start, but also allows us to check for resource
				// availability before dequeueing
				node.NewContainerWithAcquiredResourcesAsync(req.Request, func(c *container.Container) {
					execLocally(req, c, false)
				}, func(e error) {
					logging.L().Error("failed to create queued container", "req_id", req.Id(), "function", req.Fun.Name, "err", e)
					dropRequest(req, worker.ContainerError)
					p.drainQueue()
				})
			} else {
				tryDequeueing = false
			}
		} else if errors.Is(err, node.OutOfResourcesErr) {
			tryDequeueing = false
		} else {
			// other error
			logging.L().Error("failed to acquire queued container", "req_id", req.Id(), "function", req.Fun.Name, "err", err)
			p.queue.dequeue()
			dropRequest(req, worker.ContainerError)
		}
	}

}

func (p *Local) OnArrival(r *Request) {
	reason, ok := tryLocal(r)
	if ok {
		return
	}
	if reason != worker.InsufficientResources || p.queue == nil {
		dropRequest(r, reason)
		return
	}
	p.queue.Lock()
	defer p.queue.Unlock()
	if !p.queue.enqueue(r) {
		dropRequest(r, worker.QueueFull)
		return
	}
	logging.L().Debug("queued request", "req_id", r.Id(), "function", r.Fun.Name, "queue_length", p.queue.len())
}
