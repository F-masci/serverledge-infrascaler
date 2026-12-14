package infracontroller

import (
	"context"

	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer adapts Controller to the generated infrascalerv1.InfraControllerServiceServer interface.
type GRPCServer struct {
	infrascalerv1.UnimplementedInfraControllerServiceServer
	controller *Controller
}

// NewGRPCServer wraps controller in a gRPC service handler.
func NewGRPCServer(controller *Controller) *GRPCServer {
	return &GRPCServer{controller: controller}
}

// RegisterGRPCService registers the InfraControllerService on an existing gRPC server.
func RegisterGRPCService(srv *grpc.Server, controller *Controller) {
	infrascalerv1.RegisterInfraControllerServiceServer(srv, NewGRPCServer(controller))
}

// ObserveRing handles the ObserveRing RPC and returns the current RingObservation.
func (s *GRPCServer) ObserveRing(ctx context.Context, req *infrascalerv1.ObserveRingRequest) (*infrascalerv1.RingObservation, error) {
	obs, err := s.controller.ObserveRing(ctx, req)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "observe ring failed: %v", err)
	}
	return obs, nil
}

// ExecuteScalingCommand handles the ExecuteScalingCommand RPC with idempotent command tracking.
func (s *GRPCServer) ExecuteScalingCommand(ctx context.Context, cmd *infrascalerv1.ScalingCommand) (*infrascalerv1.ScalingResult, error) {
	if cmd == nil || cmd.CommandId == "" {
		return nil, status.Error(codes.InvalidArgument, "command_id is required")
	}
	res, err := s.controller.ExecuteCommand(ctx, cmd)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "execute scaling command failed: %v", err)
	}
	return res, nil
}

// GetCommandStatus handles the GetCommandStatus RPC for reconciling a previously issued command_id.
func (s *GRPCServer) GetCommandStatus(_ context.Context, req *infrascalerv1.GetCommandStatusRequest) (*infrascalerv1.ScalingResult, error) {
	if req == nil || req.CommandId == "" {
		return nil, status.Error(codes.InvalidArgument, "command_id is required")
	}
	res, ok := s.controller.GetCommandStatus(req.CommandId)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "command_id %q not found", req.CommandId)
	}
	return res, nil
}

// WakeRing handles the WakeRing RPC triggered by the Load Balancer on scale-to-zero wake-on-demand.
func (s *GRPCServer) WakeRing(ctx context.Context, req *infrascalerv1.WakeRingRequest) (*infrascalerv1.ScalingResult, error) {
	res, err := s.controller.WakeRing(ctx, req)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "wake ring failed: %v", err)
	}
	return res, nil
}
