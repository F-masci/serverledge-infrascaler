package policy

import (
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/peer"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// EdgeOnly implements scheduler.policy=edgeonly. Requests that disallow
// forwarding try a local warm or cold container immediately. Other requests
// first reuse an unexpired per-function edge destination without revalidation.
// On a cache miss, only neighbors with known status, AcceptsOffload, a
// compatible architecture and positive available memory qualify. The largest
// available memory wins, with ties going to the first neighbor encountered.
//
// A nil neighbor list drops the request immediately. For a non-nil list
// with no eligible target, scheduler.fallback.local enables one local attempt.
// Local failures retain the architecture, capacity or container error reason.
// There is no FIFO, cloud route or retry after a failed HTTP exchange.
// Completions do not trigger scheduling.
type EdgeOnly struct {
	fallbackLocal bool
	mu            sync.RWMutex
	targets       map[string]edgeTarget
}

type edgeTarget struct {
	host    string
	expires time.Time
}

func (p *EdgeOnly) Init() {
	p.fallbackLocal = config.GetBool(config.SCHEDULING_FALLBACK_LOCAL, false)
	p.targets = make(map[string]edgeTarget)
}

func (*EdgeOnly) OnCompletion(*function.Function, *function.ExecutionReport) {}

func (p *EdgeOnly) OnArrival(r *Request) {
	if r.CanDoOffloading {
		host, neighborsKnown := p.destination(r.Fun)
		if host != "" {
			handleOffload(r, host, "")
			return
		}
		if !neighborsKnown || !p.fallbackLocal {
			dropRequest(r, worker.NoOffloadTarget)
			return
		}
	}
	if reason, ok := tryLocal(r); !ok {
		dropRequest(r, reason)
	}
}

func (p *EdgeOnly) destination(f *function.Function) (host string, neighborsKnown bool) {
	p.mu.RLock()
	cached := p.targets[f.Name]
	p.mu.RUnlock()
	if time.Now().Before(cached.expires) {
		return cached.host, true
	}
	neighbors := peer.NearestNeighbors()
	if neighbors == nil {
		return "", false
	}
	statuses := peer.NeighborStatuses()
	var maxMem int64
	for _, n := range neighbors {
		status, ok := statuses[n.Key]
		if ok && status.AcceptsOffload && f.SupportsArch(n.Arch) && status.AvailableMemory > maxMem {
			maxMem = status.AvailableMemory
			host = n.APIUrl()
		}
	}
	if host != "" {
		ttl := time.Duration(config.GetInt(config.OFFLOADING_CACHE_VALIDITY, 60)) * time.Second
		p.mu.Lock()
		p.targets[f.Name] = edgeTarget{host: host, expires: time.Now().Add(ttl)}
		p.mu.Unlock()
	}
	return host, true
}
