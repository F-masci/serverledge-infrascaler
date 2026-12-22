package lb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/mab"
	"github.com/serverledge-faas/serverledge/internal/peer"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

var currentTargets []*middleware.ProxyTarget

func newBalancer(targets []*middleware.ProxyTarget) (middleware.ProxyBalancer, bool) {
	// old Load Balancer: return middleware.NewRoundRobinBalancer(targets)
	isArchAware := config.GetBool(config.Arch_AWARENESS, false)

	if isArchAware {
		return NewGeneralLoadBalancer(targets), true
	}
	return NewArchitectureUnawareBalancer(targets), false
}

func StartReverseProxy(e *echo.Echo, region string) {
	targets, err := getTargets(region)
	if err != nil {
		logging.L().Error("cannot connect to registry to retrieve targets", "err", err)
		os.Exit(2)
	}

	logging.L().Info("initializing reverse proxy", "targets", len(targets))
	balancer, isAware := newBalancer(targets)
	setActiveBalancer(balancer)
	currentTargets = targets

	// Custom ProxyConfig to process custom headers and update available memory of each targets after they
	// executed a function.
	// These headers are set after the execution of the function on the target node, so the free memory already
	// includes the memory freed by the function, once it's executed.
	proxyConfig := middleware.ProxyConfig{
		Balancer: balancer,
		Skipper:  lbProxySkipper,

		// We use ModifyResponse to process these headers
		ModifyResponse: func(res *http.Response) error {

			// Here we read the body, and then we restore it. This is done to avoid a potential race condition:
			// the main thread of this LB will send the body back to the original user/caller, since it's acting as a
			// reverse proxy. In the meantime UpdateBandit will try to read the same stream of data to get the
			// stats about the execution, to update the bandit. Even if the goroutine tries to restore the response after
			// reading it, chaches are that that won't happen quick eough (and it will not be a reliable solution anyway),
			// so the solution here is the following:
			// 1. We read the response body
			// 2. We extract the fileds needed to update the bandit, and we pass those to UpdateBandit
			// 3. We restore the response body so that it can be read by the ProxyBalancer in order to send it back to the user.
			// All of this is because we don't want to call UpdateBandit synchronously, since that would add more
			// latency for the final user.
			bodyBytes, err := io.ReadAll(res.Body)
			if err != nil {
				return err
			}
			_ = res.Body.Close()

			res.Body = io.NopCloser(bytes.NewBuffer(bodyBytes)) // reset the body, as discussed earlier

			// Extract the necessary data for UpdateBandit
			nodeArch := res.Header.Get("Serverledge-Node-Arch")
			reqPath := res.Request.URL.Path
			reqID := res.Request.Header.Get("Serverledge-MAB-Request-ID")
			machineTag := res.Header.Get("Serverledge-Node-Tag")

			nodeName :=
				res.Header.Get(
					"Serverledge-Node-Name",
				)

			if isAware {
				// The decision record must be retrieved before the goroutine is started.
				// This ensures that the proxy cleanup cannot delete it in the meantime.
				decision, hasDecision := mab.GlobalDecisionStorage.RetrieveAndDelete(reqID)

				if hasDecision {
					feedback := mab.ExecutionFeedback{NodeName: nodeName}

					go func(data []byte, path string, tag string, decision mab.DecisionRecord, feedback mab.ExecutionFeedback) {
						if err := mab.UpdateBandit(data, path, tag, decision, feedback); err != nil {
							logging.L().Warn("failed to update MAB bandit", "path", path, "tag", tag, "err", err)
						}
					}(
						bodyBytes,
						reqPath,
						machineTag,
						decision,
						feedback,
					)
				}
			}

			freeMemStr := res.Header.Get("Serverledge-Free-Mem")
			freeCpuStr := res.Header.Get("Serverledge-Free-CPU")
			timestampStr := res.Header.Get("Serverledge-Timestamp")
			warmStartStr := res.Header.Get("Serverledge-Warm-Start")
			latencyCostStr := res.Header.Get("Serverledge-Latency-Cost-S")

			if warmStartStr != "" {
				latencyCostS, _ := strconv.ParseFloat(latencyCostStr, 64)
				if res.Request != nil {
					if holdStr := res.Request.Header.Get("Serverledge-Hold-Wait-S"); holdStr != "" {
						if holdWaitS, err := strconv.ParseFloat(holdStr, 64); err == nil && holdWaitS > 0 {
							latencyCostS += holdWaitS
						}
					}
				}
				isColdStart := warmStartStr != "true"
				RingTelemetry.RecordCompletion(machineTag, isColdStart, latencyCostS)
				lbCounters.completedRequests.Add(1)
				if isColdStart {
					lbCounters.coldStarts.Add(1)
				}
			}

			if nodeName != "" && freeMemStr != "" {
				freeMem, err := strconv.ParseInt(freeMemStr, 10, 64)
				freeCpu, err2 := strconv.ParseFloat(freeCpuStr, 64)
				timestamp, err3 := strconv.ParseInt(timestampStr, 10, 64)

				if err == nil && err2 == nil && err3 == nil {
					NodeMetrics.Update(nodeName, freeMem, 0, timestamp, freeCpu)

					logging.L().Debug("updated node capacity from response headers", "node", nodeName, "free_mb", freeMem, "free_cpu", freeCpu)
				} else {
					logging.L().Warn("failed to parse node capacity headers", "node", nodeName, "mem_err", err, "cpu_err", err2)
				}
			}

			// Remove the no-longer-needed headers
			res.Header.Del("Serverledge-Node-Name")
			res.Header.Del("Serverledge-Free-Mem")
			res.Header.Del("Serverledge-Free-CPU")
			res.Header.Del("Serverledge-MAB-Request-ID")
			res.Header.Del("Serverledge-Node-Tag")
			res.Header.Del("Serverledge-Warm-Start")
			res.Header.Del("Serverledge-Latency-Cost-S")

			// for experiments: we need to know which node ran the function
			res.Header.Set("Serverledge-Node-Arch", nodeArch)

			return nil
		},
	}

	// Mount LB administrative telemetry routes before starting the proxy middleware.
	RegisterTelemetryRoutes(e)

	// This is where the custom proxy is configured, so that when no supported architectures are found,
	// the system does not panic but instead returns an HTTP response with status code 429 – Too Many Requests
	e.Use(proxyErrorMiddleware)
	e.Use(middleware.ProxyWithConfig(proxyConfig))

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	if e.Server != nil {
		e.Server.RegisterOnShutdown(cancelWatch)
	}
	go updateTargets(watchCtx, balancer, region)

	portNumber := config.GetInt(config.API_PORT, 1323)
	addr := fmt.Sprintf(":%d", portNumber)
	logging.L().Info("serving HTTP proxy", "addr", addr, "area", region)
	if err := e.Start(addr); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logging.L().Error("HTTP proxy server error", "addr", addr, "err", err)
		os.Exit(1)
	}
}

func lbProxySkipper(c echo.Context) bool {
	return transferControlProxySkipper(c) || telemetryProxySkipper(c)
}

func getTargets(region string) ([]*middleware.ProxyTarget, error) {
	cloudNodes, err := registration.GetNodesInArea(region, false, 0)
	if err != nil {
		return nil, err
	}

	targets := make([]*middleware.ProxyTarget, 0, len(cloudNodes))
	for _, target := range cloudNodes {
		logging.L().Debug("discovered worker target", "node", target.Key, "url", target.APIUrl())
		// TODO: etcd should NOT contain URLs, but only host and port...
		parsedUrl, err := url.Parse(target.APIUrl())
		if err != nil {
			return nil, err
		}
		machineTag := target.MachineTag
		if machineTag == "" {
			machineTag = target.Arch
		}

		targetMeta := echo.Map{
			"arch":        target.Arch,
			"machine_tag": machineTag,
			"weight":      target.Weight,
		}

		targets = append(targets, &middleware.ProxyTarget{
			Name: target.Key,
			URL:  parsedUrl,
			Meta: targetMeta},
		)
	}

	logging.L().Debug("fetched targets from etcd", "count", len(targets))

	return targets, nil
}

// syncWakeableRings registers all per-ring Infra Controllers discovered in etcd with the
// LB's WakeOnDemandHolder so 0-node rings trigger scaling exclusively on their Infra Controller.
func syncWakeableRings(balancer middleware.ProxyBalancer, region string) {
	glb, ok := balancer.(*GeneralLoadBalancer)
	if !ok {
		return
	}

	holder := glb.wakeHolder
	ics, err := registration.GetInfraControllersInArea(region)
	if err != nil {
		logging.L().Warn("failed to discover infra controllers", "err", err)
		return
	}

	for ringID, ic := range ics {
		addr := fmt.Sprintf("%s:%d", ic.IPAddress, ic.APIPort)
		ringTimeout := time.Duration(ic.HoldTimeoutS * float64(time.Second))
		holder.RegisterRing(ringID, ic.Arch, ringTimeout, NewGRPCRingWaker(addr))

		// If MAB is enabled, add the ring as an arm to the bandit manager for exploration/exploitation.
		if glb.mode == MAB && holder.IsWakeable(ringID) {
			mab.GlobalBanditManager.AddArmToAll(ringID)
		}
	}
}

// updateTargets keeps the load balancer's target list synchronized with etcd in
// a single goroutine (avoiding concurrent writes to currentTargets). It combines
// immediate membership reconciliation driven by etcd watch events with a periodic
// full refresh that also updates cached CPU/memory metrics for retained nodes.
func updateTargets(ctx context.Context, balancer middleware.ProxyBalancer, region string) {
	sleepTime := config.GetInt(config.LB_REFRESH_INTERVAL, 30)
	if sleepTime <= 0 {
		sleepTime = 30
	}
	ticker := time.NewTicker(time.Duration(sleepTime) * time.Second)
	defer ticker.Stop()

	watchEvents, err := registration.WatchAreaNodes(ctx, region)
	if err != nil {
		logging.L().Warn("cannot start etcd node watch; falling back to periodic polling", "area", region, "err", err)
	}
	icWatchEvents, err := registration.WatchInfraControllers(ctx, region)
	if err != nil {
		logging.L().Warn("cannot start etcd infra-controller watch", "area", region, "err", err)
	}
	syncWakeableRings(balancer, region)

	for {
		select {
		case <-ctx.Done():
			// Proxy is shutting down; stop the background reconciliation loop cleanly.
			return
		case _, ok := <-icWatchEvents:
			// Event-driven discovery when an Infra Controller registers or restarts in etcd.
			if !ok {
				icWatchEvents = nil
				continue
			}
			logging.L().Debug("infra controller membership change detected via etcd watch")
			syncWakeableRings(balancer, region)
		case _, ok := <-watchEvents:
			// Immediate membership change (node join/leave/metadata change) from etcd watch.
			if !ok {
				// Watch channel closed; disable this branch and keep periodic polling active.
				watchEvents = nil
				continue
			}
			logging.L().Debug("node membership change detected via etcd watch")
			targets, err := getTargets(region)
			if err != nil {
				logging.L().Warn("cannot update targets after watch event", "err", err)
				continue
			}
			// Reconcile membership immediately without re-polling /status on unchanged targets.
			reconcileTargets(balancer, targets, false)
		case <-ticker.C:
			// Periodic safety-net reconciliation and /status refresh for retained targets.
			logging.L().Debug("running periodic targets refresh")
			targets, err := getTargets(region)
			if err != nil {
				logging.L().Warn("cannot update targets", "err", err)
				continue // otherwise we update everything with a nil target array, removing all targets from the LB list!
			}
			reconcileTargets(balancer, targets, true)
		}
	}
}

// reconcileTargets reconciles discovered endpoints against currentTargets.
// When pollRetained is true, retained targets whose metadata did not change have
// their /status refreshed once; watch-driven updates pass pollRetained=false so
// membership changes take effect immediately without redundant status polling.
func reconcileTargets(balancer middleware.ProxyBalancer, targets []*middleware.ProxyTarget, pollRetained bool) {
	toKeep := make([]bool, len(currentTargets))
	refreshed := make([]bool, len(currentTargets))
	for i := range currentTargets {
		toKeep[i] = false
	}
	for _, t := range targets {
		toAdd := true
		for i, curr := range currentTargets {
			if curr.Name == t.Name {
				// A name can be reused with a different endpoint, weight, or routing metadata.
				hasSameURL := curr.URL.String() == t.URL.String()
				hasSameArch := getTargetArch(curr) == getTargetArch(t)
				hasSameMachineTag := getTargetMachineTag(curr) == getTargetMachineTag(t)
				hasSameWeight := getTargetWeight(curr) == getTargetWeight(t)

				if !hasSameURL || !hasSameArch || !hasSameMachineTag || !hasSameWeight {
					balancer.RemoveTarget(curr.Name)
					balancer.AddTarget(t)
					refreshed[i] = true // AddTarget already fetches the new target status.
				}

				toKeep[i] = true
				toAdd = false
				break
			}
		}
		if toAdd {
			logging.L().Info("target added", "node", t.Name, "tag", getTargetMachineTag(t), "url", t.URL.String())
			lbCounters.targetsAdded.Add(1)
			balancer.AddTarget(t)
		}
	}

	toRemove := make([]string, 0)
	for i, curr := range currentTargets {
		if !toKeep[i] {
			logging.L().Info("target removed", "node", curr.Name, "tag", getTargetMachineTag(curr))
			lbCounters.targetsRemoved.Add(1)
			toRemove = append(toRemove, curr.Name)
		} else if pollRetained && !refreshed[i] {
			// If we keep this node, then we'll update its info about free memory
			nodeInfo := GetSingleTargetInfo(curr)
			if nodeInfo != nil {
				totalMemory := nodeInfo.TotalMemory
				availableMemoryMb := nodeInfo.AvailableMemory
				freeCpu := nodeInfo.TotalCPU - nodeInfo.UsedCPU
				NodeMetrics.Update(curr.Name, availableMemoryMb, totalMemory, nodeInfo.LastUpdateTime, freeCpu)
			}
		}
	}
	for _, curr := range toRemove {
		balancer.RemoveTarget(curr)
	}

	currentTargets = targets
}

// GetSingleTargetInfo queries GET /status on target via the shared peer.FetchWorkerStatus helper.
// FIXME: This is a temporary workaround. The retry logic should be moved into FetchNodeStatus itself,
// and the LB should not need to know about it. In addition, the retry logic should be configurable via
// a timeout or max attempts, rather than hard-coded.
func GetSingleTargetInfo(target *middleware.ProxyTarget) *peer.WorkerStatus {
	// Retry briefly so a freshly registered worker has time to finish binding its HTTP server
	// before being exposed in the hash ring and waking held scale-to-zero requests.
	for attempt := 0; attempt < 15; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		statusInfo, err := peer.FetchWorkerStatus(ctx, nil, target.URL.String())
		cancel()
		if err == nil {
			return statusInfo
		}
		if attempt < 14 {
			time.Sleep(100 * time.Millisecond)
		} else {
			logging.L().Warn("failed to poll target /status", "node", target.Name, "url", target.URL.String(), "err", err)
		}
	}
	return nil
}
