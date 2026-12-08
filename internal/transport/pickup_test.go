package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"orderflow/internal/domain"
	"orderflow/internal/pickup"
	pb "orderflow/proto/pickup"
)

type pickupRepo struct {
	pickup.Repository
	slot domain.PickupSlot
	err  error
}

func (r *pickupRepo) Create(_ context.Context, s domain.PickupSlot) (domain.PickupSlot, error) {
	return s, r.err
}
func (r *pickupRepo) Get(context.Context, string) (domain.PickupSlot, error) { return r.slot, r.err }
func (r *pickupRepo) List(context.Context) ([]domain.PickupSlot, error) {
	return []domain.PickupSlot{r.slot}, r.err
}
func (r *pickupRepo) SetCapacity(_ context.Context, _ string, n int) (domain.PickupSlot, error) {
	s := r.slot
	s.Capacity = n
	return s, r.err
}
func (r *pickupRepo) Complete(context.Context, string) (domain.PickupReservation, error) {
	return domain.PickupReservation{Status: domain.Completed}, r.err
}
func (r *pickupRepo) Release(context.Context, string) error { return r.err }

func TestPickupRoutes(t *testing.T) {
	r := &pickupRepo{slot: domain.PickupSlot{ID: domain.NewID()}}
	h := PickupRoutes(pickup.New(r))
	base := "/api/pickup/slots"
	path := base + "/" + r.slot.ID
	request(t, h, "GET", "/health", "", 200)
	request(t, h, "GET", base, "", 200)
	request(t, h, "GET", path, "", 200)
	request(t, h, "GET", base+"/bad", "", 400)
	start := time.Now().UTC().Add(time.Hour)
	body := `{"start_at":"` + start.Format(time.RFC3339) + `","end_at":"` + start.Add(30*time.Minute).Format(time.RFC3339) + `","capacity":5}`
	request(t, h, "POST", base, body, 201)
	request(t, h, "POST", base, `{"capacity":5}`, 400)
	request(t, h, "POST", base, `{"unknown":1}`, 400)
	request(t, h, "PATCH", path+"/capacity", `{"capacity":3}`, 200)
	request(t, h, "PATCH", path+"/capacity", `{}`, 400)
	request(t, h, "PATCH", path+"/capacity", `bad`, 400)
	complete := "/api/pickup/orders/" + domain.NewID() + "/complete"
	request(t, h, "POST", complete, "", 200)
	r.err = domain.ErrConflict
	request(t, h, "POST", complete, "", 409)
	request(t, h, "POST", base, body, 409)
}

func TestPickupGRPC(t *testing.T) {
	r := &pickupRepo{slot: domain.PickupSlot{ID: domain.NewID(), CreateSlot: domain.CreateSlot{StartAt: time.Now().Add(time.Hour)}, Available: 1}}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterPickupServiceServer(server, &PickupGRPC{Service: pickup.New(r)})
	go server.Serve(listener)
	defer server.Stop()
	defer listener.Close()
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := NewPickupClient(conn)
	ctx := context.Background()
	if err = client.CheckSlotAvailability(ctx, r.slot.ID); err != nil {
		t.Fatal(err)
	}
	if err = client.CheckSlotAvailability(ctx, "bad"); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if err = client.CancelReservation(ctx, domain.NewID()); err != nil {
		t.Fatal(err)
	}
	r.slot.Available = 0
	if err = client.CheckSlotAvailability(ctx, r.slot.ID); err != domain.ErrSlotUnavailable {
		t.Fatal(err)
	}
	r.err = domain.ErrConflict
	if err = client.CancelReservation(ctx, domain.NewID()); err != domain.ErrConflict {
		t.Fatal(err)
	}
	r.err = domain.ErrNotFound
	if err = client.CheckSlotAvailability(ctx, r.slot.ID); err != domain.ErrSlotUnavailable {
		t.Fatal(err)
	}
	server.Stop()
	if err = client.CheckSlotAvailability(ctx, r.slot.ID); err != domain.ErrPickupUpstream {
		t.Fatal(err)
	}
}
