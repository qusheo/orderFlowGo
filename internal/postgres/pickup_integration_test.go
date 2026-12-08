package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"orderflow/internal/domain"
)

// integrationDB создаёт уникальную схему и применяет SQL проекта в тестовой базе.
func integrationDB(t *testing.T, service string) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_URL")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	ctx := context.Background()
	admin, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "test_" + strings.ReplaceAll(domain.NewID(), "-", "")
	if _, err = admin.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := admin.ExecContext(ctx, `DROP SCHEMA `+schema+` CASCADE`)
		if err != nil {
			t.Error(err)
		}
		admin.Close()
	})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	db, err := Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	initial, err := os.ReadFile("../../deploy/01-init.sql")
	if err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../deploy/03-pickup.sql")
	if err != nil {
		t.Fatal(err)
	}
	initSQL := strings.ReplaceAll(string(initial), "\r\n", "\n")
	pickupSQL := strings.ReplaceAll(string(migration), "\r\n", "\n")
	var script string
	switch service {
	case "pickup":
		script = strings.Split(pickupSQL, "\\connect pickup_db\n")[1]
	case "order":
		script = strings.Split(initSQL, "\\connect orders_db\n")[1]
		script += strings.Split(strings.Split(pickupSQL, "\\connect orders_db\n")[1], "\\connect pickup_db")[0]
	case "product":
		script = strings.Split(strings.Split(initSQL, "\\connect products_db\n")[1], "\\connect orders_db")[0]
	default:
		t.Fatal("unknown service")
	}
	if _, err = db.ExecContext(ctx, script); err != nil {
		t.Fatal(err)
	}
	return db
}

func createTestSlot(t *testing.T, r Pickups, capacity int) domain.PickupSlot {
	t.Helper()
	start := time.Now().UTC().Add(time.Hour)
	s, err := r.Create(context.Background(), domain.PickupSlot{ID: domain.NewID(), CreateSlot: domain.CreateSlot{StartAt: start, EndAt: start.Add(30 * time.Minute), Capacity: capacity}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func pickupEvent(slotID string) domain.Event {
	e := domain.NewEvent(domain.OrderCreated, domain.NewID(), nil, "")
	e.PickupSlotID = slotID
	return e
}

func readEvents(t *testing.T, db *sql.DB) []domain.Event {
	t.Helper()
	rows, err := db.Query(`SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var events []domain.Event
	for rows.Next() {
		var payload []byte
		if err = rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		var event domain.Event
		if err = json.Unmarshal(payload, &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return events
}

func TestPickupConcurrentReservations(t *testing.T) {
	r := Pickups{DB: integrationDB(t, "pickup")}
	ctx := context.Background()
	slot := createTestSlot(t, r, 5)
	const attempts = 20
	var workers sync.WaitGroup
	errs := make(chan error, attempts)
	for i := 0; i < attempts; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); errs <- r.Reserve(ctx, pickupEvent(slot.ID)) }()
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.Get(ctx, slot.ID)
	if err != nil || got.Booked != 5 || got.Available != 0 {
		t.Fatal(got, err)
	}
	var successes, failures int
	for _, e := range readEvents(t, r.DB) {
		switch e.Type {
		case domain.PickupReserved:
			successes++
		case domain.PickupReservationFailed:
			failures++
		}
	}
	if successes != 5 || failures != attempts-5 {
		t.Fatal(successes, failures)
	}
	if _, err = r.SetCapacity(ctx, slot.ID, 4); err != domain.ErrConflict {
		t.Fatal(err)
	}
	if _, err = r.SetCapacity(ctx, slot.ID, 6); err != nil {
		t.Fatal(err)
	}
	available, err := r.List(ctx)
	if err != nil || len(available) != 1 || available[0].Available != 1 {
		t.Fatal(available, err)
	}
}

func TestPickupDuplicatesAndCompletion(t *testing.T) {
	r := Pickups{DB: integrationDB(t, "pickup")}
	ctx := context.Background()
	slot := createTestSlot(t, r, 1)
	e := pickupEvent(slot.ID)
	for i := 0; i < 2; i++ {
		if err := r.Reserve(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if len(readEvents(t, r.DB)) != 1 {
		t.Fatal("duplicate reservation event")
	}
	if _, err := r.Complete(ctx, e.OrderID); err != domain.ErrConflict {
		t.Fatal(err)
	}
	if err := r.Confirm(ctx, e.OrderID); err != nil {
		t.Fatal(err)
	}
	completed, err := r.Complete(ctx, e.OrderID)
	if err != nil || completed.Status != domain.Completed || completed.CompletedAt == nil {
		t.Fatal(completed, err)
	}
	again, err := r.Complete(ctx, e.OrderID)
	if err != nil || !again.CompletedAt.Equal(*completed.CompletedAt) || len(readEvents(t, r.DB)) != 2 {
		t.Fatal(again, err)
	}
	if err = r.Release(ctx, e.OrderID); err != domain.ErrConflict {
		t.Fatal(err)
	}
	slot, err = r.Get(ctx, slot.ID)
	if err != nil || slot.Available != 0 {
		t.Fatal(slot, err)
	}
	available, err := r.List(ctx)
	if err != nil || len(available) != 0 {
		t.Fatal(available, err)
	}
}

func TestPickupCancelBeforeCreate(t *testing.T) {
	r := Pickups{DB: integrationDB(t, "pickup")}
	ctx := context.Background()
	slot := createTestSlot(t, r, 1)
	e := pickupEvent(slot.ID)
	if err := r.Release(ctx, e.OrderID); err != nil {
		t.Fatal(err)
	}
	if err := r.Reserve(ctx, e); err != nil {
		t.Fatal(err)
	}
	got, err := r.Get(ctx, slot.ID)
	if err != nil || got.Available != 1 || len(readEvents(t, r.DB)) != 0 {
		t.Fatal(got, err)
	}
}

func TestPickupCancelCompleteRace(t *testing.T) {
	r := Pickups{DB: integrationDB(t, "pickup")}
	ctx := context.Background()
	slot := createTestSlot(t, r, 20)
	for i := 0; i < 20; i++ {
		e := pickupEvent(slot.ID)
		if err := r.Reserve(ctx, e); err != nil {
			t.Fatal(err)
		}
		if err := r.Confirm(ctx, e.OrderID); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		cancelled, completed := make(chan error, 1), make(chan error, 1)
		go func() { <-start; cancelled <- r.Release(ctx, e.OrderID) }()
		go func() { <-start; _, err := r.Complete(ctx, e.OrderID); completed <- err }()
		close(start)
		cancelErr, completeErr := <-cancelled, <-completed
		if !((cancelErr == nil && errors.Is(completeErr, domain.ErrConflict)) || (completeErr == nil && errors.Is(cancelErr, domain.ErrConflict))) {
			t.Fatal(cancelErr, completeErr)
		}
	}
}

func TestPickupSlotConstraints(t *testing.T) {
	r := Pickups{DB: integrationDB(t, "pickup")}
	ctx := context.Background()
	slot := createTestSlot(t, r, 1)
	overlap := slot
	overlap.ID = domain.NewID()
	if _, err := r.Create(ctx, overlap); err != domain.ErrConflict {
		t.Fatal(err)
	}
	adjacent := slot
	adjacent.ID = domain.NewID()
	adjacent.StartAt = slot.EndAt
	adjacent.EndAt = slot.EndAt.Add(30 * time.Minute)
	if _, err := r.Create(ctx, adjacent); err != nil {
		t.Fatal(err)
	}
	missing := pickupEvent(domain.NewID())
	if err := r.Reserve(ctx, missing); err != nil {
		t.Fatal(err)
	}
	if events := readEvents(t, r.DB); len(events) != 1 || events[0].Type != domain.PickupReservationFailed {
		t.Fatal(events)
	}
	if _, err := r.DB.ExecContext(ctx, `UPDATE pickup_slots SET start_at=now()-interval '1 hour',end_at=now()-interval '30 minutes' WHERE id=$1`, slot.ID); err != nil {
		t.Fatal(err)
	}
	if err := r.Reserve(ctx, pickupEvent(slot.ID)); err != nil {
		t.Fatal(err)
	}
	events := readEvents(t, r.DB)
	if len(events) != 2 || events[1].Type != domain.PickupReservationFailed {
		t.Fatal(events)
	}
}
