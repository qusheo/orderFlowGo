package product

import (
	"context"
	"errors"
	"testing"

	"orderflow/internal/domain"
)

type memoryRepo struct {
	p                        domain.Product
	err                      error
	gets, reserves, releases int
}

func (r *memoryRepo) Create(_ context.Context, p domain.Product) (domain.Product, error) {
	r.p = p
	return p, r.err
}
func (r *memoryRepo) Get(_ context.Context, _ string) (domain.Product, error) {
	r.gets++
	return r.p, r.err
}
func (r *memoryRepo) List(context.Context) ([]domain.Product, error) {
	return []domain.Product{r.p}, r.err
}
func (r *memoryRepo) Update(_ context.Context, id string, p domain.Product) (domain.Product, error) {
	p.ID = id
	p.Quantity = r.p.Quantity
	r.p = p
	return p, r.err
}
func (r *memoryRepo) SetStock(_ context.Context, _ string, n int) (domain.Product, error) {
	r.p.Quantity = n
	return r.p, r.err
}
func (r *memoryRepo) Delete(context.Context, string) error { return r.err }
func (r *memoryRepo) Reserve(_ context.Context, e domain.Event) ([]string, error) {
	r.reserves++
	return []string{e.Items[0].ProductID}, r.err
}
func (r *memoryRepo) Release(context.Context, domain.Event) ([]string, error) {
	r.releases++
	return []string{r.p.ID}, r.err
}

type memoryCache struct {
	p             domain.Product
	valid         bool
	sets, deletes int
}

func (c *memoryCache) Get(context.Context, string) (domain.Product, error) {
	if !c.valid {
		return domain.Product{}, errors.New("miss")
	}
	return c.p, nil
}
func (c *memoryCache) Set(_ context.Context, p domain.Product) error {
	c.p = p
	c.valid = true
	c.sets++
	return nil
}
func (c *memoryCache) Delete(context.Context, string) error { c.valid = false; c.deletes++; return nil }

func TestCatalogAndCache(t *testing.T) {
	ctx := context.Background()
	r := &memoryRepo{}
	c := &memoryCache{}
	s := New(r, c)
	if _, err := s.Create(ctx, domain.Product{}); err == nil {
		t.Fatal("invalid create")
	}
	p, err := s.Create(ctx, domain.Product{Name: " Book ", PriceCents: 200, Quantity: 5})
	if err != nil || p.Name != "Book" || !domain.ValidID(p.ID) {
		t.Fatal(p, err)
	}
	if _, err = s.Get(ctx, p.ID); err != nil || r.gets != 1 || c.sets != 1 {
		t.Fatal("cache miss")
	}
	if _, err = s.Get(ctx, p.ID); err != nil || r.gets != 1 {
		t.Fatal("cache hit")
	}
	if _, err = s.Get(ctx, "bad"); err == nil {
		t.Fatal("invalid id")
	}
	if _, err = s.Update(ctx, p.ID, domain.Product{Name: "New", PriceCents: 300}); err != nil || c.valid || r.p.Quantity != 5 {
		t.Fatal("update")
	}
	if _, err = s.Update(ctx, "bad", p); err == nil {
		t.Fatal("invalid update")
	}
	if _, err = s.Update(ctx, p.ID, domain.Product{}); err == nil {
		t.Fatal("invalid product")
	}
	if _, err = s.SetStock(ctx, p.ID, 4); err != nil || r.p.Quantity != 4 {
		t.Fatal("stock")
	}
	if _, err = s.SetStock(ctx, p.ID, -1); err == nil {
		t.Fatal("invalid stock")
	}
	if list, err := s.List(ctx); err != nil || len(list) != 1 {
		t.Fatal("list")
	}
	if err = s.Delete(ctx, p.ID); err != nil || c.deletes != 3 {
		t.Fatal("delete")
	}
	if s.Delete(ctx, "bad") == nil {
		t.Fatal("invalid delete")
	}
	r.err = domain.ErrNotFound
	if _, err = s.Get(ctx, p.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestAvailabilityAndEvents(t *testing.T) {
	ctx := context.Background()
	p := domain.Product{ID: domain.NewID(), Quantity: 5}
	r := &memoryRepo{p: p}
	c := &memoryCache{valid: true, p: domain.Product{Quantity: 100}}
	s := New(r, c)
	items := []domain.Item{{ProductID: p.ID, Quantity: 3}}
	if got, err := s.CheckAvailability(ctx, items); err != nil || got[0].Quantity != 5 || r.gets != 1 {
		t.Fatal("must use database")
	}
	if _, err := s.CheckAvailability(ctx, nil); err == nil {
		t.Fatal("invalid items")
	}
	items[0].Quantity = 6
	if _, err := s.CheckAvailability(ctx, items); !errors.Is(err, domain.ErrUnavailable) {
		t.Fatal(err)
	}
	r.err = domain.ErrNotFound
	if _, err := s.CheckAvailability(ctx, items); !errors.Is(err, domain.ErrUnavailable) {
		t.Fatal(err)
	}
	r.err = errors.New("db")
	if _, err := s.CheckAvailability(ctx, items); err != r.err {
		t.Fatal(err)
	}
	r.err = nil
	orderID := domain.NewID()
	e := domain.NewEvent(domain.OrderCreated, orderID, items, "")
	if err := s.HandleEvent(ctx, e); err != nil || r.reserves != 1 || c.valid {
		t.Fatal("reserve", err)
	}
	if err := s.HandleEvent(ctx, domain.NewEvent(domain.OrderCancelled, orderID, nil, "")); err != nil || r.releases != 1 {
		t.Fatal("release", err)
	}
	if s.HandleEvent(ctx, domain.Event{}) == nil || s.HandleEvent(ctx, domain.NewEvent(domain.ProductReserved, orderID, nil, "")) == nil {
		t.Fatal("invalid event")
	}
	r.err = errors.New("db")
	if s.HandleEvent(ctx, e) != r.err {
		t.Fatal("event error")
	}
	r.err = nil
	if _, err := New(r, nil).Get(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
}
