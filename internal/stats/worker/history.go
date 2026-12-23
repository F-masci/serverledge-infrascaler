package worker

import (
	"sync"
	"time"
)

// Invocation retains only the outcome observed by this worker.
type Invocation struct {
	Finished                             time.Time
	Function                             string
	Async, Warm, Remote, Failed, Dropped bool
	Reason                               DropReason
	Elapsed                              time.Duration
	SLOEvaluated, SLOMet                 bool
}

type invocationHistory struct {
	mu          sync.Mutex
	entries     [5]Invocation
	next, count int
}

func (h *invocationHistory) add(v Invocation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	v.Finished = time.Now()
	h.entries[h.next] = v
	h.next = (h.next + 1) % len(h.entries)
	h.count = min(h.count+1, len(h.entries))
}

// RecentInvocations returns a detached copy, newest first.
func (s *Store) RecentInvocations() []Invocation {
	h := &s.history
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]Invocation, h.count)
	for i := range out {
		out[i] = h.entries[(h.next+len(h.entries)-1-i)%len(h.entries)]
	}
	return out
}
