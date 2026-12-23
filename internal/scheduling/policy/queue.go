package policy

import (
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// circularFifoQueue defines a circular queue
type circularFifoQueue struct {
	sync.Mutex
	data     []*Request
	capacity int
	head     int
	tail     int
	size     int
}

// newFIFOQueue creates a queue
func newFIFOQueue(n int) *circularFifoQueue {
	if n < 1 {
		return nil
	}
	worker.Default.SetQueue(0, n)
	return &circularFifoQueue{
		data:     make([]*Request, n),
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
func (q *circularFifoQueue) enqueue(v *Request) bool {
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
func (q *circularFifoQueue) dequeue() *Request {
	if q.isEmpty() {
		return nil
	}
	v := q.data[q.head]
	q.data[q.head] = nil
	q.head = (q.head + 1) % q.capacity
	q.size--
	worker.Default.SetQueue(q.size, q.capacity)

	now := time.Now()
	v.QueueDuration = now.Sub(v.queuedAt)
	// ExecutionReport measures from arrival, including the first scheduling attempt.
	v.ArrivalToDequeue = now.Sub(v.Arrival)

	return v
}

func (q *circularFifoQueue) front() *Request {
	if q.isEmpty() {
		return nil
	}
	return q.data[q.head]
}

// Len returns the current length of the queue
func (q *circularFifoQueue) len() int {
	return q.size
}
