package transport

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"orderflow/internal/config"
	"orderflow/internal/domain"
	"orderflow/internal/pickup"
	pb "orderflow/proto/pickup"
)

type PickupGRPC struct {
	pb.UnimplementedPickupServiceServer
	Service *pickup.Service
}

func (s *PickupGRPC) CheckSlotAvailability(ctx context.Context, r *pb.CheckSlotAvailabilityRequest) (*pb.CheckSlotAvailabilityResponse, error) {
	if err := s.Service.CheckSlotAvailability(ctx, r.GetSlotId()); err != nil {
		return nil, grpcError(err)
	}
	return &pb.CheckSlotAvailabilityResponse{}, nil
}

func (s *PickupGRPC) CancelReservation(ctx context.Context, r *pb.CancelReservationRequest) (*pb.CancelReservationResponse, error) {
	if err := s.Service.CancelReservation(ctx, r.GetOrderId()); err != nil {
		return nil, grpcError(err)
	}
	return &pb.CancelReservationResponse{}, nil
}

type PickupClient struct{ Client pb.PickupServiceClient }

func NewPickupClient(conn grpc.ClientConnInterface) PickupClient {
	return PickupClient{Client: pb.NewPickupServiceClient(conn)}
}

func (c PickupClient) CheckSlotAvailability(ctx context.Context, slotID string) error {
	ctx, cancel := context.WithTimeout(ctx, config.GRPCTimeout)
	defer cancel()
	_, err := c.Client.CheckSlotAvailability(ctx, &pb.CheckSlotAvailabilityRequest{SlotId: slotID})
	return pickupClientError(err, domain.ErrSlotUnavailable)
}

func (c PickupClient) CancelReservation(ctx context.Context, orderID string) error {
	ctx, cancel := context.WithTimeout(ctx, config.GRPCTimeout)
	defer cancel()
	_, err := c.Client.CancelReservation(ctx, &pb.CancelReservationRequest{OrderId: orderID})
	return pickupClientError(err, domain.ErrConflict)
}

func pickupClientError(err, conflict error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.NotFound, codes.FailedPrecondition:
		return conflict
	case codes.InvalidArgument:
		return domain.ErrInvalid
	default:
		return domain.ErrPickupUpstream
	}
}
