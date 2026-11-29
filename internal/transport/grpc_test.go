package transport

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"orderflow/internal/domain"
	"orderflow/internal/product"
	pb "orderflow/proto/product"
)

func TestGRPC(t *testing.T) {
	ctx := context.Background()
	p := domain.Product{ID: domain.NewID(), Name: "Book", Quantity: 5, PriceCents: 100}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterProductServiceServer(server, &ProductGRPC{Service: product.New(productRepo{p: p}, nil)})
	go server.Serve(listener)
	defer server.Stop()
	defer listener.Close()
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := NewProductClient(conn)
	if got, err := client.CheckAvailability(ctx, []domain.Item{{ProductID: p.ID, Quantity: 2}}); err != nil || got[0].PriceCents != 100 {
		t.Fatal(got, err)
	}
	if _, err := client.CheckAvailability(ctx, []domain.Item{{ProductID: p.ID, Quantity: 10}}); err != domain.ErrUnavailable {
		t.Fatal(err)
	}
	if _, err := client.CheckAvailability(ctx, nil); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if got, err := client.Client.GetProduct(ctx, &pb.GetProductRequest{Id: p.ID}); err != nil || got.GetId() != p.ID {
		t.Fatal(got, err)
	}
	if _, err := client.Client.GetProduct(ctx, &pb.GetProductRequest{Id: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
}
