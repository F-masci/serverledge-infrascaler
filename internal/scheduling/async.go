package scheduling

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/utils"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func publishAsyncResponse(reqId string, response function.Response) {
	etcdClient, err := utils.GetEtcdClient()
	if err != nil {
		logging.L().Error("etcd client unavailable for async response", "req_id", reqId, "err", err)
		os.Exit(1)
	}

	ctx := context.Background()

	resp, err := etcdClient.Grant(ctx, 1800) // 30 min
	if err != nil {
		logging.L().Error("failed to grant async response lease", "req_id", reqId, "err", err)
		os.Exit(1)
	}

	key := fmt.Sprintf("async/%s", reqId)
	payload, err := json.Marshal(response)
	if err != nil {
		logging.L().Error("failed to encode async response", "req_id", reqId, "err", err)
		return
	}

	_, err = etcdClient.Put(ctx, key, string(payload), clientv3.WithLease(resp.ID))
	if err != nil {
		logging.L().Error("failed to publish async response", "req_id", reqId, "err", err)
		os.Exit(1)
	}
}
