package postgres

import (
	"context"
	"testing"

	"orderflow/internal/domain"
)

// TestSagaCompensation проверяет обе ветки отказа между реальными SQL-репозиториями.
func TestSagaCompensation(t *testing.T) {
	for _, unavailable := range []string{"product", "pickup"} {
		t.Run(unavailable, func(t *testing.T) {
			ctx := context.Background()
			products := Products{DB: integrationDB(t, "product")}
			pickups := Pickups{DB: integrationDB(t, "pickup")}
			orders := Orders{DB: integrationDB(t, "order")}
			quantity := 5
			if unavailable == "product" {
				quantity = 0
			}
			p, err := products.Create(ctx, domain.Product{ID: domain.NewID(), Name: "Bread", PriceCents: 100, Quantity: quantity})
			if err != nil {
				t.Fatal(err)
			}
			slot := createTestSlot(t, pickups, 1)
			if unavailable == "pickup" {
				if err = pickups.Reserve(ctx, pickupEvent(slot.ID)); err != nil {
					t.Fatal(err)
				}
			}
			e := pickupEvent(slot.ID)
			e.Items = []domain.Item{{ProductID: p.ID, Quantity: 1}}
			_, err = orders.Create(ctx, domain.Order{ID: e.OrderID, CustomerName: "Alice", Status: domain.Pending, PickupSlotID: slot.ID, TotalCents: 100, Items: []domain.OrderItem{{Item: e.Items[0], PriceCents: 100}}}, e)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = products.Reserve(ctx, e); err != nil {
				t.Fatal(err)
			}
			if err = pickups.Reserve(ctx, e); err != nil {
				t.Fatal(err)
			}
			results := append(readEvents(t, products.DB), readEvents(t, pickups.DB)...)
			// Отказ приходит раньше успешного результата: компенсация всё равно должна сохраниться.
			for _, kind := range []string{domain.ProductReservationFailed, domain.PickupReservationFailed, domain.ProductReserved, domain.PickupReserved} {
				for _, result := range results {
					if result.OrderID == e.OrderID && result.Type == kind {
						for i := 0; i < 2; i++ {
							if err = orders.ApplyResult(ctx, result); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
			}
			got, err := orders.Get(ctx, e.OrderID)
			if err != nil || got.Status != domain.Rejected {
				t.Fatal(got, err)
			}
			events := readEvents(t, orders.DB)
			if len(events) != 2 || events[1].Type != domain.OrderCancelled {
				t.Fatal(events)
			}
			for i := 0; i < 2; i++ {
				if _, err = products.Release(ctx, events[1]); err != nil {
					t.Fatal(err)
				}
				if err = pickups.Release(ctx, e.OrderID); err != nil {
					t.Fatal(err)
				}
			}
			p, err = products.Get(ctx, p.ID)
			if err != nil || p.Quantity != quantity {
				t.Fatal(p, err)
			}
			slot, err = pickups.Get(ctx, slot.ID)
			wantAvailable := 1
			if unavailable == "pickup" {
				wantAvailable = 0
			}
			if err != nil || slot.Available != wantAvailable {
				t.Fatal(slot, err)
			}
		})
	}
}

func TestSagaConcurrentResults(t *testing.T) {
	r := Orders{DB: integrationDB(t, "order")}
	ctx := context.Background()
	e := pickupEvent(domain.NewID())
	_, err := r.Create(ctx, domain.Order{ID: e.OrderID, CustomerName: "Alice", Status: domain.Pending, PickupSlotID: e.PickupSlotID, TotalCents: 100}, e)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, kind := range []string{domain.ProductReserved, domain.PickupReserved} {
		go func(kind string) { results <- r.ApplyResult(ctx, domain.NewEvent(kind, e.OrderID, nil, "")) }(kind)
	}
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.Get(ctx, e.OrderID)
	if err != nil || got.Status != domain.Confirmed {
		t.Fatal(got, err)
	}
	events := readEvents(t, r.DB)
	if len(events) != 2 || events[1].Type != domain.OrderConfirmed {
		t.Fatal(events)
	}
	for i := 0; i < 2; i++ {
		if err = r.ApplyResult(ctx, domain.NewEvent(domain.PickupCompleted, e.OrderID, nil, "")); err != nil {
			t.Fatal(err)
		}
	}
	got, err = r.Get(ctx, e.OrderID)
	if err != nil || got.Status != domain.Completed {
		t.Fatal(got, err)
	}
}

func TestPickupCancellationRecovery(t *testing.T) {
	ctx := context.Background()
	pickups := Pickups{DB: integrationDB(t, "pickup")}
	orders := Orders{DB: integrationDB(t, "order")}
	slot := createTestSlot(t, pickups, 1)
	e := pickupEvent(slot.ID)
	_, err := orders.Create(ctx, domain.Order{ID: e.OrderID, CustomerName: "Alice", Status: domain.Pending, PickupSlotID: slot.ID, TotalCents: 100}, e)
	if err != nil {
		t.Fatal(err)
	}
	if err = pickups.Reserve(ctx, e); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{domain.ProductReserved, domain.PickupReserved} {
		if err = orders.ApplyResult(ctx, domain.NewEvent(kind, e.OrderID, nil, "")); err != nil {
			t.Fatal(err)
		}
	}
	if err = pickups.Confirm(ctx, e.OrderID); err != nil {
		t.Fatal(err)
	}
	// gRPC освободил резерв, но Order не получил ответ и не выполнил Cancel.
	if err = pickups.Release(ctx, e.OrderID); err != nil {
		t.Fatal(err)
	}
	for _, event := range readEvents(t, pickups.DB) {
		if event.Type == domain.PickupCancelled {
			for i := 0; i < 2; i++ {
				if err = orders.ApplyResult(ctx, event); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	got, err := orders.Get(ctx, e.OrderID)
	if err != nil || got.Status != domain.Cancelled {
		t.Fatal(got, err)
	}
	events := readEvents(t, orders.DB)
	if len(events) != 3 || events[2].Type != domain.OrderCancelled {
		t.Fatal(events)
	}
	if _, err = pickups.Complete(ctx, e.OrderID); err != domain.ErrConflict {
		t.Fatal(err)
	}
}

func TestSagaOutboxFailureRollsBack(t *testing.T) {
	r := Orders{DB: integrationDB(t, "order")}
	ctx := context.Background()
	e := pickupEvent(domain.NewID())
	_, err := r.Create(ctx, domain.Order{ID: e.OrderID, CustomerName: "Alice", Status: domain.Pending, PickupSlotID: e.PickupSlotID, TotalCents: 100}, e)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.DB.Exec(`ALTER TABLE outbox ADD CONSTRAINT reject_compensation CHECK (payload->>'event_type' != 'order.cancelled')`); err != nil {
		t.Fatal(err)
	}
	if err = r.ApplyResult(ctx, domain.NewEvent(domain.PickupReservationFailed, e.OrderID, nil, "full")); err == nil {
		t.Fatal("expected outbox failure")
	}
	got, err := r.Get(ctx, e.OrderID)
	if err != nil || got.Status != domain.Pending {
		t.Fatal(got, err)
	}
}
