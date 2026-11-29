package cache

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"

	"orderflow/internal/domain"
)

func TestRedis(t *testing.T) {
	srv := miniredis.RunT(t)
	r := New(srv.Addr())
	defer r.Client.Close()
	ctx := context.Background()
	p := domain.Product{ID: domain.NewID(), Name: "Book", PriceCents: 100}
	if _, err := r.Get(ctx, p.ID); err == nil {
		t.Fatal("expected miss")
	}
	if err := r.Set(ctx, p); err != nil {
		t.Fatal(err)
	}
	if got, err := r.Get(ctx, p.ID); err != nil || got.ID != p.ID {
		t.Fatal(got, err)
	}
	srv.FastForward(TTL)
	if _, err := r.Get(ctx, p.ID); err == nil {
		t.Fatal("expired")
	}
	if err := r.Set(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Get(ctx, p.ID); err == nil {
		t.Fatal("not deleted")
	}
}
