package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/client"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/httperr"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/peer"

	"github.com/serverledge-faas/serverledge/internal/stats/worker"
	"github.com/serverledge-faas/serverledge/internal/telemetry"
	"github.com/serverledge-faas/serverledge/internal/workflow"
	"github.com/serverledge-faas/serverledge/utils"

	"go.opentelemetry.io/otel/attribute"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
)

const (
	ErrorReasonHeader     = httperr.HeaderReason
	ErrorOriginHeader     = httperr.HeaderOrigin
	ErrorOriginIDHeader   = httperr.HeaderOriginID
	ErrorOriginIPHeader   = httperr.HeaderOriginIP
	ErrorOriginAreaHeader = httperr.HeaderOriginArea
	ErrorOriginTagHeader  = httperr.HeaderOriginTag
)

type ErrorReason = httperr.Reason

const (
	ReasonNodeDraining         = httperr.ReasonNodeDraining
	ReasonFunctionNotFound     = httperr.ReasonFunctionNotFound
	ReasonWorkflowNotFound     = httperr.ReasonWorkflowNotFound
	ReasonInvalidRequest       = httperr.ReasonInvalidRequest
	ReasonOutOfResources       = httperr.ReasonOutOfResources
	ReasonInvocationFailed     = httperr.ReasonInvocationFailed
	ReasonInvalidRuntime       = httperr.ReasonInvalidRuntime
	ReasonInvalidResourceLimit = httperr.ReasonInvalidResourceLimit
	ReasonAlreadyExists        = httperr.ReasonAlreadyExists
	ReasonRegistryUnavailable  = httperr.ReasonRegistryUnavailable
)

func errorResponse(c echo.Context, status int, reason ErrorReason, message string) error {
	return httperr.Write(c, status, httperr.OriginWorker, reason, message)
}

var requestsPool = sync.Pool{
	New: func() any {
		return new(function.Request)
	},
}

var workflowInvocationRequestPool = sync.Pool{
	New: func() any {
		return new(workflow.Request)
	},
}

// GetFunctions handles a request to list the function available in the system.
func GetFunctions(c echo.Context) error {
	list, err := function.GetAll()
	if err != nil {
		return errorResponse(c, http.StatusServiceUnavailable, ReasonRegistryUnavailable, "")
	}
	return c.JSON(http.StatusOK, list)
}

// InvokeFunction handles a function invocation request.
func InvokeFunction(c echo.Context) error {

	admitted := node.TryAcquireRequest()
	worker.Default.RecordHTTPAdmission(admitted)
	if !admitted {
		return errorResponse(c, http.StatusServiceUnavailable, ReasonNodeDraining, "Node is draining")
	}

	// Tracks whether ownership of node.ReleaseRequest() has been transferred to an
	// async execution goroutine. For synchronous calls and any early return/panic,
	// released stays false so this defer releases the in-flight slot. For async
	// invocations, released is set to true before spawning the goroutine, which
	// calls ReleaseRequest() once background execution actually completes.
	released := false
	defer func() {
		if !released {
			node.ReleaseRequest()
		}
	}()

	funcName := c.Param("fun")
	fun, ok := function.GetFunction(funcName)
	if !ok {
		log.Printf("Dropping request for unknown fun '%s'\n", funcName)
		return errorResponse(c, http.StatusNotFound, ReasonFunctionNotFound, "Function unknown")
	}

	var invocationRequest client.InvocationRequest
	err := json.NewDecoder(c.Request().Body).Decode(&invocationRequest)
	if err != nil && err != io.EOF {
		log.Printf("Could not parse request: %v\n", err)
		return errorResponse(c, http.StatusBadRequest, ReasonInvalidRequest, fmt.Sprintf("Could not parse request: %v", err))
	}
	r := requestsPool.Get().(*function.Request)
	defer requestsPool.Put(r)
	r.Fun = fun
	r.Params = invocationRequest.Params
	r.Arrival = time.Now()
	r.MaxRespT = invocationRequest.QoSMaxRespT
	r.Class = invocationRequest.QoSClass
	// A forced cold start measures this worker, even if forwarding was requested.
	r.ForceCold = invocationRequest.ForceCold
	r.CanDoOffloading = invocationRequest.CanDoOffloading && !r.ForceCold
	r.Async = invocationRequest.Async
	r.ReturnOutput = invocationRequest.ReturnOutput

	reqId := fmt.Sprintf("%s-%s%d", funcName, node.LocalNode.String()[len(node.LocalNode.String())-5:], r.Arrival.Nanosecond())
	r.Ctx = context.WithValue(context.Background(), "ReqId", reqId)

	// Tracing
	if telemetry.DefaultTracer != nil {
		ctx, span := telemetry.DefaultTracer.Start(r.Ctx, "invocation")
		r.Ctx = ctx
		span.SetAttributes(attribute.String("function", r.Fun.Name))
		defer span.End()
	}

	setMetricsHeaders := func() {
		// These headers will be used by the Load Balancer (if there is one), to get fresh updates on the free
		// memory of each node after the execution of every function.
		c.Response().Header().Set("Serverledge-Node-Name", node.LocalNode.Key)
		allocation := node.AllocationSnapshot()
		freeMem := allocation.AvailableMemory()
		freeCPU := allocation.AvailableCPUs()
		c.Response().Header().Set("Serverledge-Free-Mem", fmt.Sprintf("%d", freeMem))
		c.Response().Header().Set("Serverledge-Timestamp", fmt.Sprintf("%d", time.Now().Unix()))
		c.Response().Header().Set("Serverledge-Free-CPU", fmt.Sprintf("%f", freeCPU))
		c.Response().Header().Set("Serverledge-Node-Arch", runtime.GOARCH) // used by the MAB to update correct arm
		c.Response().Header().Set("Serverledge-Node-Tag", node.LocalNode.MachineTag)
		if reqID := c.Request().Header.Get("Serverledge-MAB-Request-ID"); reqID != "" {
			c.Response().Header().Set("Serverledge-MAB-Request-ID", reqID)
		}

	}

	if r.Async {
		// The handler returns its pooled object before asynchronous execution ends.
		// Give the worker a separate value; this also preserves the original request ID.
		asyncRequest := *r
		released = true
		go func(req *function.Request) {
			defer node.ReleaseRequest()
			scheduling.SubmitAsyncRequest(req)
		}(&asyncRequest)
		setMetricsHeaders()
		return c.JSON(http.StatusOK, function.AsyncResponse{ReqId: r.Id()})
	}

	executionReport, err := scheduling.SubmitRequest(r)
	setMetricsHeaders()

	if errors.Is(err, node.OutOfResourcesErr) {
		return errorResponse(c, http.StatusTooManyRequests, ReasonOutOfResources, "")
	} else if err != nil {
		log.Printf("Invocation failed: %v\n", err)
		return errorResponse(c, http.StatusInternalServerError, ReasonInvocationFailed, "Invocation failed")
	} else {
		latencyCostS := executionReport.ResponseTime - executionReport.Duration
		if r.Fun.SLOTargetS > 0 {
			latencyCostS = executionReport.ResponseTime - r.Fun.SLOTargetS
		}
		// The LB applies the SLO after including wake-up time, so it needs the signed margin.
		if c.Request().Header.Get("Serverledge-MAB-Request-ID") != "" {
			c.Response().Header().Set("Serverledge-Latency-Delta-S", strconv.FormatFloat(latencyCostS, 'g', -1, 64))
			c.Response().Header().Set("Serverledge-Response-Time-S", strconv.FormatFloat(executionReport.ResponseTime, 'g', -1, 64))
		}
		latencyCostS = max(0, latencyCostS)
		c.Response().Header().Set("Serverledge-Warm-Start", fmt.Sprintf("%t", executionReport.IsWarmStart))
		c.Response().Header().Set("Serverledge-Latency-Cost-S", fmt.Sprintf("%f", latencyCostS))
		return c.JSON(http.StatusOK, function.Response{Success: true, ExecutionReport: *executionReport})
	}
}

// PollAsyncResult checks for the result of an asynchronous invocation.
func PollAsyncResult(c echo.Context) error {
	reqId := c.Param("reqId")
	if len(reqId) < 0 {
		return c.String(http.StatusNotFound, "")
	}

	etcdClient, err := utils.GetEtcdClient()
	if err != nil {
		log.Println("Could not connect to Etcd")
		return errorResponse(c, http.StatusServiceUnavailable, ReasonRegistryUnavailable, "Failed to connect to the Global Registry")
	}

	ctx := context.Background()

	key := fmt.Sprintf("async/%s", reqId)
	res, err := etcdClient.Get(ctx, key)
	if err != nil {
		log.Println(err)
		return c.String(http.StatusInternalServerError, "Could not retrieve results")
	}

	if len(res.Kvs) == 1 {
		payload := res.Kvs[0].Value
		return c.JSONBlob(http.StatusOK, payload)
	} else {
		return c.String(http.StatusNotFound, "")
	}
}

// CreateOrUpdateFunction handles a function creation/update request.
func CreateOrUpdateFunction(c echo.Context) error {
	var f function.Function
	err := json.NewDecoder(c.Request().Body).Decode(&f)
	if err != nil && err != io.EOF {
		log.Printf("Could not parse request: %v\n", err)
		return err
	}

	if f.CPUDemand <= 0 || math.IsNaN(f.CPUDemand) || math.IsInf(f.CPUDemand, 0) {
		return errorResponse(c, http.StatusUnprocessableEntity, ReasonInvalidResourceLimit, "Invalid CPU limit")
	}

	pattern := getFunctionTagPatternForAPI(&f)
	if pattern != "" {
		normalizedPattern := normalizeTagPatternForAPI(pattern)
		if _, err := regexp.Compile(normalizedPattern); err != nil {
			log.Printf("Invalid tag_pattern '%s': %v\n", pattern, err)
			return errorResponse(c, http.StatusBadRequest, ReasonInvalidRequest, "Invalid tag_pattern")
		}
	}

	var isUpdate bool

	if c.Path() != "/update" {
		_, ok := function.GetFunction(f.Name) // TODO: we would need a system-wide lock here...
		if ok {
			log.Printf("Dropping request for already existing function '%s'\n", f.Name)
			return errorResponse(c, http.StatusConflict, ReasonAlreadyExists, "")
		}

		isUpdate = false
		log.Printf("New request: creation of %s\n", f.Name)
	} else {
		log.Printf("New request: creation/update of %s\n", f.Name)
		isUpdate = true
	}

	// Check that the selected runtime exists
	if f.Runtime != container.CUSTOM_RUNTIME {
		selectedRuntime, ok := container.RuntimeToInfo[f.Runtime]
		if !ok {
			log.Printf("User indicated unknown runtime: %s\n", f.Runtime)
			return errorResponse(c, http.StatusUnprocessableEntity, ReasonInvalidRuntime, "Invalid runtime.")
		}
		f.SupportedArchs = []string{container.X86, container.ARM}
		if f.MaxConcurrency > 1 && !selectedRuntime.ConcurrencySupported {
			log.Printf("Forcing max concurrency = 1 for runtime %s\n", f.Runtime)
			f.MaxConcurrency = 1
		}
	} else {
		if f.MaxConcurrency > 1 {
			log.Printf("Forcing max concurrency = 1 for runtime %s\n", f.Runtime)
			f.MaxConcurrency = 1
		}
		// If we have a custom runtime, then f.CustomImage will contain the image name
		runtime, ok := container.CustomRuntimeToInfo[f.CustomImage]
		if !ok {
			//If I've never seen this custom runtime before, I'll add it to the map
			archs, err := container.GetFactory().GetImageArchitectures(f.CustomImage)
			if err != nil {
				log.Printf("Failed to get image architectures for image %s: %v\n", f.CustomImage, err)
				return c.String(http.StatusInternalServerError, "Failed to get image architectures")
			}

			/* CustomRuntimeToInfo value "Image" is the empty string to save (just a little) memory. In fact, f.CustomImage
			is the image name, and it's used as the key for the map. In the case of a custom runtime, the attribute f.Runtime
			is simply "custom", and so it's not usable as a key for the map, and it's not worth keeping it in memory since it's
			useless here (we already know is a custom runtime because the image is in CustomRuntimeToInfo). So what is actually
			of interest here is the field Architectures, that will be used to keep track of where this function can be executed
			(only x86 nodes, only ARM or both). I chose to use RuntimeInfo to keep it consistent with the map RuntimeToInfo
			that we use for default runtimes (and images), without creating an overly specific data structure just for this case.
			This way, future lookup for compatible architectures can be made the same way for both default and custom runtimes.
			*/
			runtime = container.RuntimeInfo{
				Image:                "",
				InvocationCmd:        nil,
				ConcurrencySupported: false,
				Architectures:        archs,
			}

			container.CustomRuntimeToInfo[f.CustomImage] = runtime
		}

		// Now we know that "runtime" contains info about the runtime of this function, both if it is a new one or one
		// we already saw
		f.SupportedArchs = runtime.Architectures // also inside the function to leverage etcd for offloading

	}

	if f.MemoryMB < 1 {
		return errorResponse(c, http.StatusUnprocessableEntity, ReasonInvalidResourceLimit, "Invalid memory limit")
	}

	if f.MaxConcurrency <= 0 {
		f.MaxConcurrency = 1
	}

	err = f.SaveToEtcd()
	if err != nil {
		log.Printf("Failed creation: %v\n", err)
		return c.JSON(http.StatusServiceUnavailable, "")
	}

	if isUpdate {
		// terminate any warm container after the update
		node.ShutdownWarmContainersFor(&f)
	}

	response := struct{ Created string }{f.Name}
	return c.JSON(http.StatusOK, response)
}

// DeleteFunction handles a function deletion request.
func DeleteFunction(c echo.Context) error {
	var f function.Function
	err := json.NewDecoder(c.Request().Body).Decode(&f)
	if err != nil && err != io.EOF {
		log.Printf("Could not parse request: %v\n", err)
		return err
	}

	_, ok := function.GetFunction(f.Name) // TODO: we would need a system-wide lock here...
	if !ok {
		log.Printf("Dropping request for non existing function '%s'\n", f.Name)
		return c.String(http.StatusNotFound, "Unknown function")
	}

	log.Printf("New request: deleting %s\n", f.Name)
	err = f.Delete()
	if err != nil {
		log.Printf("Failed deletion: %v\n", err)
		return c.String(http.StatusServiceUnavailable, "")
	}

	// Delete local warm containers
	node.ShutdownWarmContainersFor(&f)

	response := struct{ Deleted string }{f.Name}
	return c.JSON(http.StatusOK, response)
}

// GetServerStatus simple api to check the current server status
func GetServerStatus(c echo.Context) error {
	response := peer.LocalWorkerStatus()
	avg, err := worker.LoadAverage()
	if err != nil {
		avg = []float64{-1, -1, -1}
	}
	response.LoadAvg = avg
	response.LastUpdateTime = time.Now().Unix()
	return c.JSON(http.StatusOK, response)
}

// PrewarmFunction handles a prewarming request.
func PrewarmFunction(c echo.Context) error {
	if node.IsDraining() {
		return errorResponse(c, http.StatusServiceUnavailable, ReasonNodeDraining, "Node is draining")
	}

	var req client.PrewarmingRequest
	err := json.NewDecoder(c.Request().Body).Decode(&req)
	if err != nil && err != io.EOF {
		log.Printf("Could not parse request: %v\n", err)
		return errorResponse(c, http.StatusBadRequest, ReasonInvalidRequest, fmt.Sprintf("Could not parse request: %v", err))
	}

	fun, ok := function.GetFunction(req.Function)
	if !ok {
		log.Printf("Dropping request for unknown fun '%s'\n", req.Function)
		return errorResponse(c, http.StatusNotFound, ReasonFunctionNotFound, "Function unknown")
	}

	count, err := node.PrewarmInstances(fun, req.Instances, req.ForceImagePull)

	if err != nil && !errors.Is(err, node.OutOfResourcesErr) {
		log.Printf("Failed prewarming: %v\n", err)
		return c.JSON(http.StatusServiceUnavailable, "")
	}
	response := struct{ Prewarmed int64 }{count}
	return c.JSON(http.StatusOK, response)
}

func getFunctionTagPatternForAPI(f *function.Function) string {
	if f == nil {
		return ""
	}

	if f.TagPattern != "" {
		return f.TagPattern
	}

	return ""
}

func normalizeTagPatternForAPI(pattern string) string {
	if pattern == "" {
		return ""
	}

	// If it already looks like a regex, keep it.
	if strings.HasPrefix(pattern, "^") ||
		strings.HasSuffix(pattern, "$") ||
		strings.Contains(pattern, ".*") {
		return pattern
	}

	escaped := regexp.QuoteMeta(pattern)
	escaped = strings.ReplaceAll(escaped, `\*`, ".*")

	return "^" + escaped + "$"
}
