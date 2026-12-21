package infracontroller

import (
	"context"
	"log/slog"
	"path"
	"time"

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

// LoggingUnaryInterceptor returns a gRPC unary server interceptor that logs RPC completions at DEBUG
// and RPC errors at WARN (client/expected errors) or ERROR (internal errors).
func LoggingUnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		startedAt := time.Now()
		resp, err := handler(ctx, req)
		elapsed := time.Since(startedAt)
		method := path.Base(info.FullMethod)

		if err == nil {
			logger.Debug("gRPC call handled", "method", method, "code", codes.OK.String(), "duration", elapsed)
			return resp, nil
		}

		st := status.Convert(err)
		switch st.Code() {
		case codes.InvalidArgument, codes.NotFound, codes.Canceled, codes.DeadlineExceeded:
			logger.Warn("gRPC call failed", "method", method, "code", st.Code().String(), "duration", elapsed, "err", st.Message())
		default:
			logger.Error("gRPC call error", "method", method, "code", st.Code().String(), "duration", elapsed, "err", st.Message())
		}
		return resp, err
	}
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
