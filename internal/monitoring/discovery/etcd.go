// Package discovery reads area membership without registering a worker or acquiring a lease.
package discovery

import (
	"context"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/monitoring/model"
	"github.com/serverledge-faas/serverledge/internal/registration"
	client "go.etcd.io/etcd/client/v3"
)

// Resolve a registry entry to its monitoring address. Controllers advertise a separate HTTP port.
func Parse(area, key string, payload []byte) (model.Target, bool) {
	rest, ok := strings.CutPrefix(key, "registry/"+area+"/")
	parts := strings.Split(rest, "/")
	if !ok || len(parts) < 2 {
		return model.Target{}, false
	}
	id := parts[len(parts)-1]
	r, err := registration.ParseNodeRegistrationPayload(area, id, payload)
	if err != nil || id == "" {
		return model.Target{}, false
	}
	t := model.Target{ID: id, Kind: model.Worker, Ring: r.MachineTag, Arch: r.Arch, Flavor: r.Flavor}
	port := r.APIPort
	switch parts[0] {
	case "__zc":
		t.Kind = model.ZC
		t.Ring = ""
	case "__lb":
		t.Kind = model.LB
	case "__ic":
		t.Kind = model.IC
		port = r.MonitoringPort
	}
	if port > 0 && port <= 65535 && r.IPAddress != "" && !strings.ContainsAny(r.IPAddress, "/@?#%") {
		t.URL = "http://" + net.JoinHostPort(r.IPAddress, strconv.Itoa(port)) + "/monitoring"
	}
	return t, true
}

type Registry struct {
	Client    *client.Client
	Area      string
	Reconcile time.Duration
}

// Watch from the exact list revision to avoid a gap between listing and watching.
// Following disconnects keep the last inventory until a successful reconciliation.
func (r Registry) Run(ctx context.Context, apply func([]model.Target, bool)) {
	prefix := "registry/" + r.Area + "/"
	for ctx.Err() == nil {
		read, cancel := context.WithTimeout(ctx, 3*time.Second)
		resp, err := r.Client.Get(read, prefix, client.WithPrefix())
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logging.L().Warn("area discovery failed", "area", r.Area, "err", err)
			apply(nil, false)
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
				continue
			}
		}
		targets := make([]model.Target, 0, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			if t, ok := Parse(r.Area, string(kv.Key), kv.Value); ok {
				targets = append(targets, t)
			}
		}
		apply(targets, true)
		watch, stop := context.WithTimeout(ctx, r.Reconcile)
		ch := r.Client.Watch(watch, prefix, client.WithPrefix(), client.WithRev(resp.Header.Revision+1))
		select {
		case <-watch.Done():
		case <-ch:
		}
		stop()
		select {
		case <-ctx.Done():
			return
		case <-time.After(150 * time.Millisecond):
		}
	}
}
