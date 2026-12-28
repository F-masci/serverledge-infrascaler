package httperr

import (
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

const (
	HeaderReason     = "Serverledge-Error-Reason"
	HeaderOrigin     = "Serverledge-Error-Origin"
	HeaderOriginID   = "Serverledge-Error-Origin-ID"
	HeaderOriginIP   = "Serverledge-Error-Origin-IP"
	HeaderOriginArea = "Serverledge-Error-Origin-Area"
	HeaderOriginTag  = "Serverledge-Error-Origin-Tag"
)

// Origin identifies which component generated the HTTP error response.
type Origin string

const (
	OriginLB     Origin = "lb"
	OriginWorker Origin = "worker"
)

// Reason is a stable, machine-readable snake_case code describing the error cause.
type Reason string

const (
	ReasonFunctionNotFound     Reason = "function_not_found"
	ReasonWorkflowNotFound     Reason = "workflow_not_found"
	ReasonNoCapacity           Reason = "no_capacity"
	ReasonNoAvailableWorker    Reason = "no_available_worker"
	ReasonWakeTimeout          Reason = "wake_timeout"
	ReasonHardwareNotSupported Reason = "hardware_not_supported"
	ReasonRingUnavailable      Reason = "ring_unavailable"
	ReasonInternalRoutingError Reason = "internal_routing_error"

	ReasonNodeDraining         Reason = "node_draining"
	ReasonInvalidRequest       Reason = "invalid_request"
	ReasonOutOfResources       Reason = "out_of_resources"
	ReasonInvocationFailed     Reason = "invocation_failed"
	ReasonInvalidRuntime       Reason = "invalid_runtime"
	ReasonInvalidResourceLimit Reason = "invalid_resource_limit"
	ReasonAlreadyExists        Reason = "already_exists"
	ReasonRegistryUnavailable  Reason = "registry_unavailable"
)

// OriginInfo holds structured metadata about the component that produced the error.
type OriginInfo struct {
	Component Origin `json:"Component"`
	ID        string `json:"ID,omitempty"`
	IP        string `json:"IP,omitempty"`
	Area      string `json:"Area,omitempty"`
	Tag       string `json:"Tag,omitempty"`
}

// Response is the structured JSON error payload shared by LB and worker.
type Response struct {
	Success bool       `json:"Success"`
	Error   string     `json:"Error"`
	Reason  Reason     `json:"Reason,omitempty"`
	Origin  OriginInfo `json:"Origin"`
}

// Write sets the Serverledge-Error-* headers and writes the JSON error response.
func Write(c echo.Context, status int, origin Origin, reason Reason, message string) error {
	if message == "" {
		message = http.StatusText(status)
	}

	info := OriginInfo{
		Component: origin,
		ID:        node.LocalNode.Key,
		Area:      node.LocalNode.Area,
		Tag:       node.LocalNode.MachineTag,
	}
	if reg := registration.SelfRegistration; reg != nil {
		if info.ID == "" {
			info.ID = reg.NodeID.Key
		}
		if info.Area == "" {
			info.Area = reg.NodeID.Area
		}
		if info.Tag == "" {
			info.Tag = reg.NodeID.MachineTag
		}
		info.IP = reg.IPAddress
	}

	h := c.Response().Header()
	if reason != "" {
		h.Set(HeaderReason, string(reason))
	}
	if info.Component != "" {
		h.Set(HeaderOrigin, string(info.Component))
	}
	if info.ID != "" {
		h.Set(HeaderOriginID, info.ID)
	}
	if info.IP != "" {
		h.Set(HeaderOriginIP, info.IP)
	}
	if info.Area != "" {
		h.Set(HeaderOriginArea, info.Area)
	}
	if info.Tag != "" {
		h.Set(HeaderOriginTag, info.Tag)
	}

	return c.JSON(status, Response{
		Success: false,
		Error:   message,
		Reason:  reason,
		Origin:  info,
	})
}
