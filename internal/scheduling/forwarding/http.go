// Package forwarding transports remote scheduling decisions over HTTP.
package forwarding

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/serverledge-faas/serverledge/internal/client"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

var httpClient = &http.Client{Transport: &http.Transport{
	MaxIdleConns: 2500, MaxIdleConnsPerHost: 2500, IdleConnTimeout: 30 * time.Minute,
}}

// Send returns a report for synchronous invocations. Async success acknowledges
// submission only. The destination worker publishes the result.
func Send(r *function.Request, host string, async bool) (*function.ExecutionReport, error) {
	request := client.InvocationRequest{Params: r.Params, QoSClass: r.Class, QoSMaxRespT: r.MaxRespT, Async: async, ReturnOutput: !async && r.ReturnOutput}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	sent := time.Now()
	resp, err := httpClient.Post(host+"/invoke/"+r.Fun.Name, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// TODO: invalidate the cached edge destination on offload failure so a
		// saturated or unreachable neighbor is not pinned for the full cache TTL.
		if !async && resp.StatusCode == http.StatusTooManyRequests {
			return nil, node.OutOfResourcesErr
		}
		return nil, fmt.Errorf("Remote returned: %v", resp.StatusCode)
	}
	key := worker.ForwardingKey{Function: r.Fun.Name, Async: async}
	if async {
		worker.Default.RecordForwarding(key, time.Since(sent))
		return nil, nil
	}
	var response function.Response
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(payload, &response); err != nil {
		return nil, err
	}
	now := time.Now()
	worker.Default.RecordForwarding(key, now.Sub(sent))
	report := &response.ExecutionReport
	// ResponseTime includes sender scheduling. OffloadLatency is the round
	// trip minus remote InitTime and Duration. It also includes remote overhead,
	// serialization and transport, so it is not a network latency measurement.
	report.ResponseTime = now.Sub(r.Arrival).Seconds()
	report.OffloadLatency = now.Sub(sent).Seconds() - report.Duration - report.InitTime
	return report, nil
}
