package collector

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/monitoring/store"
	ic "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/infracontroller"
	"github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/lb"
	worker "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring/worker"
)

const MaxBody = 8 << 20

type Collector struct {
	Area     string
	Client   *http.Client
	Interval time.Duration
	Parallel int
	Store    *store.Store
	OnRound  func(time.Time, model.Round)
}

func (c Collector) Fetch(ctx context.Context, t model.Target) (*model.Sample, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
	if err != nil {
		return nil, "invalid address"
	}
	if t.Kind == model.Worker {
		req.URL.RawQuery = "recent=true"
	}
	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, "request failed"
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 || resp.StatusCode == 405 {
		return nil, "unsupported"
	}
	if resp.StatusCode != 200 {
		return nil, http.StatusText(resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBody+1))
	if err != nil || len(body) > MaxBody {
		return nil, "invalid response size"
	}
	var header struct {
		Version  int             `json:"schema_version"`
		Instance string          `json:"instance_id"`
		At       time.Time       `json:"sampled_at"`
		Area     string          `json:"area"`
		ID       string          `json:"node_id"`
		Stats    json.RawMessage `json:"stats"`
	}
	if json.Unmarshal(body, &header) != nil || header.At.IsZero() || header.Instance == "" || header.Area != c.Area || header.ID != t.ID || len(header.Stats) < 2 || header.Stats[0] != '{' {
		return nil, "invalid snapshot"
	}
	if header.Version != 1 {
		return nil, "unsupported"
	}
	result := &model.Sample{Received: time.Now().UTC(), Instance: header.Instance, At: header.At, Body: body}
	switch t.Kind {
	case model.Worker:
		// Decode only the grouping key for timings. Zero-length arrays skip
		// details already retained in the raw response.
		var stats struct {
			worker.Stats
			Local []struct {
				Function string `json:"function"`
			} `json:"local_timings"`
			Pools     [0]struct{} `json:"pools"`
			Recent    [0]struct{} `json:"recent"`
			Forwarded [0]struct{} `json:"forwarding_timings"`
		}
		if json.Unmarshal(header.Stats, &stats) != nil || stats.TotalCPUs <= 0 {
			return nil, "invalid worker stats"
		}
		// Keep bulky detail data only in the raw response forwarded by the API.
		result.WithTiming = make(map[string]bool, len(stats.Local))
		for i := range stats.Local {
			result.WithTiming[stats.Local[i].Function] = true
		}
		stats.Local = nil
		result.Worker = &stats.Stats
	case model.LB:
		var stats struct {
			Traffic    *lb.Traffic `json:"traffic"`
			Rejections struct {
				Local  uint64 `json:"local_total"`
				Worker uint64 `json:"worker_total"`
			} `json:"rejections"`
			Errors struct {
				Proxy uint64 `json:"proxy_total"`
			} `json:"errors"`
		}
		if json.Unmarshal(header.Stats, &stats) != nil || stats.Traffic == nil || stats.Traffic.ReceivedTotal < 0 {
			return nil, "invalid traffic"
		}
		result.Ingress = uint64(stats.Traffic.ReceivedTotal)
		result.LocalRejected, result.UpstreamRejected = stats.Rejections.Local, stats.Rejections.Worker
		// Connection failures and timeouts are subsets of proxy_total.
		result.LBErrors = stats.Errors.Proxy
	case model.IC:
		var stats struct {
			Pool *ic.Pool `json:"pool"`
		}
		if json.Unmarshal(header.Stats, &stats) != nil || stats.Pool == nil {
			return nil, "invalid pool"
		}
	}
	return result, ""
}

// A bounded pool spreads requests across the interval. A slow collection
// finishes before the next round starts, even if a tick has already elapsed.
func (c Collector) Run(ctx context.Context) {
	var wg sync.WaitGroup
	var pending sync.WaitGroup
	var failed atomic.Int64
	jobs := make(chan model.Target)
	for i := 0; i < c.Parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				at := time.Now().UTC()
				sample, reason := c.Fetch(ctx, t)
				if sample == nil {
					failed.Add(1)
				}
				if ctx.Err() == nil {
					c.Store.Apply(t, at, sample, reason)
				}
				pending.Done()
			}
		}()
	}
	defer func() { close(jobs); wg.Wait() }()
	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		start := time.Now()
		targets := c.Store.Targets()
		for i, t := range targets {
			if i > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(c.Interval / time.Duration(len(targets)+1)):
				}
			}
			pending.Add(1)
			select {
			case jobs <- t:
			case <-ctx.Done():
				return
			}
		}
		pending.Wait()
		if c.OnRound != nil && ctx.Err() == nil {
			end := time.Now()
			elapsed := end.Sub(start)
			c.OnRound(end.UTC(), model.Round{Duration: elapsed.Seconds(), Overrun: elapsed > c.Interval, Targets: len(targets), Failed: int(failed.Swap(0))})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
