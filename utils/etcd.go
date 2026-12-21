package utils

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/connectivity"
)

var etcdClient *clientv3.Client = nil
var clientMutex sync.Mutex
var startedConnMonitor bool
var etcdReconnectionTrigger chan struct{} = nil

func GetEtcdClient() (*clientv3.Client, error) {
	clientMutex.Lock()
	defer clientMutex.Unlock()

	if etcdReconnectionTrigger == nil {
		etcdReconnectionTrigger = make(chan struct{})
	}

	// reuse client
	if etcdClient != nil {
		return etcdClient, nil
	}

	etcdHost := config.GetString(config.ETCD_ADDRESS, "localhost:2379")
	logging.L().Debug("connecting to etcd", "endpoint", etcdHost)
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdHost},
		DialTimeout: 3 * time.Second,
		// Increase limit to 10MB
		MaxCallSendMsgSize: 10 * 1024 * 1024,
		MaxCallRecvMsgSize: 10 * 1024 * 1024,
		// Silence etcd-client's internal zap JSON logger; errors are surfaced cleanly via slog.
		Logger: zap.NewNop(),
	})
	if err != nil {
		logging.L().Error("could not connect to etcd", "endpoint", etcdHost, "err", err)
		return nil, fmt.Errorf("could not connect to etcd: %w", err)
	}

	logging.L().Debug("etcd client created", "endpoint", etcdHost)

	etcdClient = cli

	if !startedConnMonitor {
		startConnectionMonitor()
		startedConnMonitor = true
	}

	return cli, nil
}

func TriggerEtcdReconnection() {
	logging.L().Debug("triggering etcd reconnection")
	select {
	case etcdReconnectionTrigger <- struct{}{}:
	default:
	}
}

func startConnectionMonitor() {
	go func() {
		for {
			conn := etcdClient.ActiveConnection()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)

			// Wait for either a state change or a manual trigger
			stateCh := make(chan bool, 1)
			go func() {
				stateCh <- conn.WaitForStateChange(ctx, conn.GetState())
			}()

			var changed bool
			select {
			case changed = <-stateCh:
				// Either timed out or state changed naturally
			case <-etcdReconnectionTrigger:
				changed = true // Treat manual trigger as a state change
			}
			cancel()

			if !changed {
				continue
			}

			state := conn.GetState()
			logging.L().Debug("etcd connection state changed", "state", state.String())

			switch state {
			case connectivity.Ready:
				logging.L().Debug("etcd connection ready")
			case connectivity.TransientFailure:
				logging.L().Warn("etcd transient failure; triggering reconnect")
				conn.Connect()
			case connectivity.Idle:
				logging.L().Debug("etcd connection idle; nudging reconnect")
				conn.Connect()
			case connectivity.Shutdown:
				logging.L().Debug("etcd connection shut down; exiting monitor")
				return
			default:
			}
		}
	}()
}
