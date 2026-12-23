package wake

import (
	"context"
	"fmt"

	infrascalerv1 "github.com/serverledge-faas/serverledge/internal/proto/infrascaler/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// NewGRPCWaker builds a RingWaker that calls the dedicated WakeRing RPC on the ring's InfraController.
func NewGRPCWaker(grpcAddr string) RingWaker {
	return func(ctx context.Context, ringID string) error {
		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("dial infracontroller %s: %w", grpcAddr, err)
		}
		defer func() { _ = conn.Close() }()

		client := infrascalerv1.NewInfraControllerServiceClient(conn)
		res, err := client.WakeRing(ctx, &infrascalerv1.WakeRingRequest{RingId: ringID})
		if err != nil {
			return err
		}

		if res.Outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_REJECTED ||
			res.Outcome == infrascalerv1.CommandOutcome_COMMAND_OUTCOME_FAILED {
			return fmt.Errorf("infracontroller rejected wake-on-demand: %s (%s)", res.Outcome, res.GetReason())
		}

		return nil
	}
}
