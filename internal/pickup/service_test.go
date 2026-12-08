package pickup

import (
	"context"
	"errors"
	"testing"
	"time"

	"orderflow/internal/domain"
)

type repositoryStub struct {
	slot   domain.PickupSlot
	err    error
	action string
}

func (r *repositoryStub) Create(_ context.Context, s domain.PickupSlot) (domain.PickupSlot, error) {
	r.slot = s
	return s, r.err
}
func (r *repositoryStub) Get(context.Context, string) (domain.PickupSlot, error) {
	return r.slot, r.err
}
func (r *repositoryStub) List(context.Context) ([]domain.PickupSlot, error) {
	return []domain.PickupSlot{r.slot}, r.err
}
func (r *repositoryStub) SetCapacity(_ context.Context, _ string, n int) (domain.PickupSlot, error) {
	r.slot.Capacity = n
	return r.slot, r.err
}
func (r *repositoryStub) Reserve(context.Context, domain.Event) error {
	r.action = "reserve"
	return r.err
}
func (r *repositoryStub) Release(context.Context, string) error { r.action = "release"; return r.err }
func (r *repositoryStub) Confirm(context.Context, string) error { r.action = "confirm"; return r.err }
func (r *repositoryStub) Complete(context.Context, string) (domain.PickupReservation, error) {
	r.action = "complete"
	return domain.PickupReservation{}, r.err
}

func TestSlots(t *testing.T) {
	ctx := context.Background()
	r := &repositoryStub{}
	s := New(r)
	start := time.Now().Add(time.Hour)
	input := domain.CreateSlot{StartAt: start, EndAt: start.Add(30 * time.Minute), Capacity: 5}
	slot, err := s.Create(ctx, input)
	if err != nil || !domain.ValidID(slot.ID) {
		t.Fatal(slot, err)
	}
	for _, invalid := range []domain.CreateSlot{{}, {StartAt: start, EndAt: start, Capacity: 5}, {StartAt: start, EndAt: input.EndAt, Capacity: 0}, {StartAt: start, EndAt: input.EndAt, Capacity: domain.MaxSlotCapacity + 1}} {
		if _, err := s.Create(ctx, invalid); !errors.Is(err, domain.ErrInvalid) {
			t.Fatal(err)
		}
	}
	if _, err := s.Get(ctx, "bad"); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if _, err := s.List(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetCapacity(ctx, slot.ID, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetCapacity(ctx, slot.ID, 0); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	r.slot.Available = 1
	if err := s.CheckSlotAvailability(ctx, slot.ID); err != nil {
		t.Fatal(err)
	}
	r.slot.Available = 0
	if err := s.CheckSlotAvailability(ctx, slot.ID); err != domain.ErrSlotUnavailable {
		t.Fatal(err)
	}
	r.slot.Available = 1
	r.slot.StartAt = time.Now().Add(-time.Hour)
	if err := s.CheckSlotAvailability(ctx, slot.ID); err != domain.ErrSlotUnavailable {
		t.Fatal(err)
	}
	r.err = domain.ErrNotFound
	if err := s.CheckSlotAvailability(ctx, slot.ID); err != r.err {
		t.Fatal(err)
	}
}

func TestReservationActions(t *testing.T) {
	ctx := context.Background()
	r := &repositoryStub{}
	s := New(r)
	orderID := domain.NewID()
	for kind, action := range map[string]string{domain.OrderCreated: "reserve", domain.OrderCancelled: "release", domain.OrderConfirmed: "confirm"} {
		e := domain.NewEvent(kind, orderID, []domain.Item{{ProductID: domain.NewID(), Quantity: 1}}, "")
		e.PickupSlotID = domain.NewID()
		if err := s.HandleEvent(ctx, e); err != nil || r.action != action {
			t.Fatal(r.action, err)
		}
	}
	if err := s.HandleEvent(ctx, domain.Event{}); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if err := s.HandleEvent(ctx, domain.NewEvent(domain.ProductReserved, orderID, nil, "")); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	e := domain.NewEvent(domain.OrderCreated, orderID, []domain.Item{{ProductID: domain.NewID(), Quantity: 1}}, "")
	if err := s.HandleEvent(ctx, e); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if _, err := s.Complete(ctx, "bad"); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if _, err := s.Complete(ctx, orderID); err != nil || r.action != "complete" {
		t.Fatal(err)
	}
	if err := s.CancelReservation(ctx, "bad"); err != domain.ErrInvalid {
		t.Fatal(err)
	}
	if err := s.CancelReservation(ctx, orderID); err != nil || r.action != "release" {
		t.Fatal(err)
	}
}
