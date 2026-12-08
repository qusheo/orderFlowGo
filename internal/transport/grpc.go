package transport

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"orderflow/internal/config"
	"orderflow/internal/domain"
	"orderflow/internal/product"
	pb "orderflow/proto/product"
)

type ProductGRPC struct {
	pb.UnimplementedProductServiceServer
	Service *product.Service
}
type ProductClient struct{ Client pb.ProductServiceClient }

// grpcError сопоставляет ошибки бизнес-логики с кодами gRPC
func grpcError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrUnavailable), errors.Is(err, domain.ErrSlotUnavailable), errors.Is(err, domain.ErrConflict):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

// toProto преобразует доменную модель товара в protobuf-сообщение
func toProto(p domain.Product) *pb.ProductResponse {
	return &pb.ProductResponse{Id: p.ID, Name: p.Name, Description: p.Description, PriceCents: p.PriceCents, Quantity: int32(p.Quantity)}
}

// GetProduct получает карточку товара через gRPC с возможностью чтения из Redis
func (s *ProductGRPC) GetProduct(ctx context.Context, r *pb.GetProductRequest) (*pb.ProductResponse, error) {
	p, err := s.Service.Get(ctx, r.GetId())
	if err != nil {
		return nil, grpcError(err)
	}
	return toProto(p), nil
}

// CheckAvailability проверяет все позиции непосредственно в базе товаров
func (s *ProductGRPC) CheckAvailability(ctx context.Context, r *pb.CheckAvailabilityRequest) (*pb.CheckAvailabilityResponse, error) {
	items := make([]domain.Item, 0, len(r.GetItems()))
	for _, i := range r.GetItems() {
		items = append(items, domain.Item{ProductID: i.GetProductId(), Quantity: int(i.GetQuantity())})
	}
	products, err := s.Service.CheckAvailability(ctx, items)
	if err != nil {
		return nil, grpcError(err)
	}
	response := &pb.CheckAvailabilityResponse{}
	for _, p := range products {
		response.Products = append(response.Products, toProto(p))
	}
	return response, nil
}

// NewProductClient создаёт клиент сгенерированного gRPC-контракта
func NewProductClient(conn grpc.ClientConnInterface) ProductClient {
	return ProductClient{Client: pb.NewProductServiceClient(conn)}
}

// CheckAvailability отправляет синхронный gRPC-запрос с ограничением времени ожидания
func (c ProductClient) CheckAvailability(ctx context.Context, items []domain.Item) ([]domain.Product, error) {
	ctx, cancel := context.WithTimeout(ctx, config.GRPCTimeout)
	defer cancel()
	r := &pb.CheckAvailabilityRequest{}
	for _, i := range items {
		r.Items = append(r.Items, &pb.Item{ProductId: i.ProductID, Quantity: int32(i.Quantity)})
	}
	response, err := c.Client.CheckAvailability(ctx, r)
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.FailedPrecondition:
			return nil, domain.ErrUnavailable
		case codes.InvalidArgument:
			return nil, domain.ErrInvalid
		default:
			return nil, domain.ErrUpstream
		}
	}
	products := make([]domain.Product, 0, len(response.GetProducts()))
	for _, p := range response.GetProducts() {
		products = append(products, domain.Product{ID: p.GetId(), Name: p.GetName(), Description: p.GetDescription(), PriceCents: p.GetPriceCents(), Quantity: int(p.GetQuantity())})
	}
	return products, nil
}
