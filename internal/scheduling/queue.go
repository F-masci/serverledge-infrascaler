package scheduling

import (
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

type queue interface {
	enqueue(r *scheduledRequest) bool
	dequeue() *scheduledRequest
	front() *scheduledRequest
	len() int
	isEmpty() bool
	isFull() bool
	Lock()
	Unlock()
}

// circularFifoQueue defines a circular queue
type circularFifoQueue struct {
	sync.Mutex
	data     []*scheduledRequest
	capacity int
	head     int
	tail     int
	size     int
}

// newFIFOQueue creates a queue
func newFIFOQueue(n int) queue {
	if n < 1 {
		return nil
	}
	worker.Default.SetQueue(0, n)
	return &circularFifoQueue{
		data:     make([]*scheduledRequest, n),
		capacity: n,
		head:     0,
		tail:     0,
		size:     0,
	}
}

// isEmpty returns true if queue is empty
func (q *circularFifoQueue) isEmpty() bool {
	return q != nil && q.size == 0
}

// isFull returns true if queue is full
func (q *circularFifoQueue) isFull() bool {
	return q.size == q.capacity
}

// Enqueue pushes an element to the back
func (q *circularFifoQueue) enqueue(v *scheduledRequest) bool {
	if q.isFull() {
		return false
	}

	v.queuedAt = time.Now()
	q.data[q.tail] = v
	q.tail = (q.tail + 1) % q.capacity
	q.size++
	worker.Default.SetQueue(q.size, q.capacity)
	return true
}

// Dequeue fetches a element from queue
func (q *circularFifoQueue) dequeue() *scheduledRequest {
	if q.isEmpty() {
		return nil
	}
	v := q.data[q.head]
	q.data[q.head] = nil
	q.head = (q.head + 1) % q.capacity
	q.size--
	worker.Default.SetQueue(q.size, q.capacity)

	now := time.Now()
	v.timing.Queue = now.Sub(v.queuedAt)
	// ExecutionReport measures from arrival, including the first scheduling attempt.
	v.QueueingTime = now.Sub(v.Arrival).Seconds()

	return v
}

func (q *circularFifoQueue) front() *scheduledRequest {
	if q.isEmpty() {
		return nil
	}
	v := q.data[q.head]
	q.data[q.head] = nil
	return v
}

// Len returns the current length of the queue
func (q *circularFifoQueue) len() int {
	return q.size
}
