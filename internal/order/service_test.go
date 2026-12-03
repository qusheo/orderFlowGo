package order

import (
	"context"
	"errors"
	"testing"

	"orderflow/internal/domain"
)

type memoryRepo struct {
	o   domain.Order
	e   domain.Event
	err error
}

func (r *memoryRepo) Create(_ context.Context, o domain.Order, e domain.Event) (domain.Order, error) {
	r.o = o
	r.e = e
	return o, r.err
}
func (r *memoryRepo) Get(context.Context, string) (domain.Order, error) { return r.o, r.err }
func (r *memoryRepo) List(context.Context) ([]domain.Order, error)      { return []domain.Order{r.o}, r.err }
func (r *memoryRepo) Cancel(_ context.Context, _ string, e domain.Event) (domain.Order, error) {
	if r.o.Status != domain.Confirmed {
		return r.o, domain.ErrConflict
	}
	r.o.Status = domain.Cancelled
	r.e = e
	return r.o, r.err
}
func (r *memoryRepo) Complete(context.Context, string) (domain.Order, error) {
	if r.o.Status != domain.Confirmed && r.o.Status != domain.Completed {
		return r.o, domain.ErrConflict
	}
	r.o.Status = domain.Completed
	return r.o, r.err
}
func (r *memoryRepo) ApplyResult(_ context.Context, e domain.Event) error {
	r.e = e
	if r.o.Status == domain.Pending {
		r.o.Status, _ = ResultStatus(e.Type)
	}
	return r.err
}

type productsStub struct {
	p   []domain.Product
	err error
}

func (p *productsStub) CheckAvailability(context.Context, []domain.Item) ([]domain.Product, error) {
	return p.p, p.err
}

func TestOrderLifecycle(t *testing.T) {
	ctx := context.Background()
	id := domain.NewID()
	r := &memoryRepo{}
	p := &productsStub{p: []domain.Product{{ID: id, PriceCents: 250, Quantity: 5}}}
	s := New(r, p)
	input := domain.CreateOrder{CustomerName: " Alice ", Items: []domain.Item{{ProductID: id, Quantity: 2}}}
	o, err := s.Create(ctx, input)
	if err != nil || o.TotalCents != 500 || o.Status != domain.Pending || o.CustomerName != "Alice" || r.e.Type != domain.OrderCreated || r.e.OrderID != o.ID {
		t.Fatal(o, err)
	}
	if got, err := s.Get(ctx, o.ID); err != nil || got.ID != o.ID {
		t.Fatal(got, err)
	}
	if got, err := s.List(ctx); err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	if _, err = s.Cancel(ctx, o.ID); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	if err = s.HandleEvent(ctx, domain.NewEvent(domain.ProductReserved, o.ID, nil, "")); err != nil || r.o.Status != domain.Confirmed {
		t.Fatal(err)
	}
	if got, err := s.Cancel(ctx, o.ID); err != nil || got.Status != domain.Cancelled || r.e.Type != domain.OrderCancelled {
		t.Fatal(got, err)
	}
	if err = s.HandleEvent(ctx, domain.NewEvent(domain.ProductReserved, o.ID, nil, "")); err != nil || r.o.Status != domain.Cancelled {
		t.Fatal("late result overwrote status")
	}
	if _, err = s.Get(ctx, "bad"); err == nil {
		t.Fatal("invalid get")
	}
	if _, err = s.Cancel(ctx, "bad"); err == nil {
		t.Fatal("invalid cancel")
	}
	if s.HandleEvent(ctx, domain.Event{}) == nil || s.HandleEvent(ctx, domain.NewEvent(domain.OrderCancelled, o.ID, nil, "")) == nil {
		t.Fatal("invalid event")
	}
}
func TestOrderFailures(t *testing.T) {
	ctx := context.Background()
	id := domain.NewID()
	r := &memoryRepo{}
	p := &productsStub{}
	s := New(r, p)
	input := domain.CreateOrder{CustomerName: "Alice", Items: []domain.Item{{ProductID: id, Quantity: 2}}}
	if _, err := s.Create(ctx, domain.CreateOrder{}); err == nil {
		t.Fatal("invalid customer")
	}
	if _, err := s.Create(ctx, domain.CreateOrder{CustomerName: "Alice"}); err == nil {
		t.Fatal("invalid items")
	}
	p.err = domain.ErrUpstream
	if _, err := s.Create(ctx, input); err != p.err {
		t.Fatal(err)
	}
	p.err = nil
	if _, err := s.Create(ctx, input); !errors.Is(err, domain.ErrUnavailable) {
		t.Fatal(err)
	}
	p.p = []domain.Product{{ID: id, Quantity: 1, PriceCents: 100}}
	if _, err := s.Create(ctx, input); !errors.Is(err, domain.ErrUnavailable) {
		t.Fatal(err)
	}
	p.p[0].Quantity = 5
	o, err := s.Create(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.HandleEvent(ctx, domain.NewEvent(domain.ProductReservationFailed, o.ID, nil, "stock")); err != nil || r.o.Status != domain.Rejected {
		t.Fatal(err)
	}
	if _, err = ResultStatus("unknown"); err == nil {
		t.Fatal("invalid result")
	}
}
