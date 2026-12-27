package function

import (
	"context"
	"fmt"
	"time"

	"github.com/serverledge-faas/serverledge/internal/profiling"
)

// Request represents a single function invocation, with a ReqId, reference to the Function, parameters and metrics data
type Request struct {
	Ctx     context.Context
	Fun     *Function
	Params  map[string]interface{}
	Arrival time.Time
	RequestQoS
	ForceCold       bool
	CanDoOffloading bool
	Async           bool
	ReturnOutput    bool
}

type RequestQoS struct {
	Class    int64
	MaxRespT float64
}

// ColdStartTiming measures one fresh container. Create, CodeCopy and Start
// are subintervals of Dispatch. RetryBackoff is already included in InitTime.
type ColdStartTiming struct {
	Create       float64 `json:"create_s"`
	CodeCopy     float64 `json:"code_copy_s"`
	Start        float64 `json:"start_s"`
	ImagePull    bool    `json:"image_pull"`
	Dispatch     float64 `json:"dispatch_s"`
	Queue        float64 `json:"fifo_s"`
	Preparation  float64 `json:"preparation_s"`
	RetryBackoff float64 `json:"retry_backoff_s"`
	Overhead     float64 `json:"overhead_s"`
}

type ExecutionReport struct {
	ColdStart      *ColdStartTiming `json:"ColdStart,omitempty"`
	Result         string
	ResponseTime   float64 // time waited by the user to get the output: completion time - arrival time
	IsWarmStart    bool
	InitTime       float64 // dispatch, FIFO, preparation and executor retry sleeps
	QueueingTime   float64 // time spent waiting in the queue
	OffloadLatency float64 // time spent offloading the request
	Duration       float64 // execution (service) time
	Output         string
	ExecutionArea  string
	ExecutionNode  string

	ResourceProfile *profiling.InvocationResourceProfile `json:"ResourceProfile,omitempty"`

	KeplerEnergy *profiling.KeplerInvocationEnergyProfile `json:"KeplerEnergy,omitempty"`
}

type Response struct {
	Success bool
	ExecutionReport
}

type AsyncResponse struct {
	ReqId string
}

func (r *Request) Id() string {
	return r.Ctx.Value("ReqId").(string)
}

func (r *Request) String() string {
	return fmt.Sprintf("[%s] Rq-%s", r.Fun.Name, r.Id())
}
