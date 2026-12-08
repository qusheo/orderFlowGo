package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"orderflow/internal/domain"
)

func mockDB(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		db.Close()
	})
	return db, m
}
func productRows(id string, quantity int) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "name", "description", "price_cents", "quantity", "created_at", "updated_at"}).AddRow(id, "Book", "", 100, quantity, time.Now(), time.Now())
}
func orderRows(id, status string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "customer_name", "status", "total_cents", "reason", "created_at", "updated_at", "pickup_slot_id"}).AddRow(id, "Alice", status, 200, "", time.Now(), time.Now(), "")
}
func orderItemRows(id string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"product_id", "quantity", "price_cents"}).AddRow(id, 2, 100)
}
func reservationRows(id string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"product_id", "quantity"}).AddRow(id, 2)
}
func execOK(m sqlmock.Sqlmock, q string) *sqlmock.ExpectedExec {
	return m.ExpectExec(q).WillReturnResult(sqlmock.NewResult(1, 1))
}
func expectOutbox(m sqlmock.Sqlmock) { execOK(m, "INSERT INTO outbox") }

func TestProductsCRUD(t *testing.T) {
	db, m := mockDB(t)
	r := Products{DB: db}
	ctx := context.Background()
	id := domain.NewID()
	p := domain.Product{ID: id, Name: "Book", PriceCents: 100, Quantity: 5}
	m.ExpectQuery("INSERT INTO products").WithArgs(id, p.Name, p.Description, p.PriceCents, p.Quantity).WillReturnRows(productRows(id, 5))
	if _, err := r.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	m.ExpectQuery("SELECT .* FROM products WHERE id=").WithArgs(id).WillReturnRows(productRows(id, 5))
	if _, err := r.Get(ctx, id); err != nil {
		t.Fatal(err)
	}
	m.ExpectQuery("SELECT .* FROM products WHERE id=").WithArgs(id).WillReturnError(sql.ErrNoRows)
	if _, err := r.Get(ctx, id); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
	m.ExpectQuery("SELECT .* FROM products WHERE NOT archived").WillReturnRows(productRows(id, 5))
	if got, err := r.List(ctx); err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	m.ExpectQuery("UPDATE products SET name=").WithArgs(id, p.Name, p.Description, p.PriceCents).WillReturnRows(productRows(id, 5))
	if _, err := r.Update(ctx, id, p); err != nil {
		t.Fatal(err)
	}
	m.ExpectQuery("UPDATE products SET quantity=").WithArgs(id, 3).WillReturnRows(productRows(id, 3))
	if _, err := r.SetStock(ctx, id, 3); err != nil {
		t.Fatal(err)
	}
	execOK(m, "UPDATE products SET archived=").WithArgs(id)
	if err := r.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	m.ExpectExec("UPDATE products SET archived=").WithArgs(id).WillReturnResult(sqlmock.NewResult(0, 0))
	if err := r.Delete(ctx, id); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestReserve(t *testing.T) {
	db, m := mockDB(t)
	r := Products{DB: db}
	ctx := context.Background()
	id := domain.NewID()
	e := domain.NewEvent(domain.OrderCreated, domain.NewID(), []domain.Item{{ProductID: id, Quantity: 2}}, "")
	m.ExpectBegin()
	execOK(m, "INSERT INTO reservations")
	m.ExpectQuery("SELECT quantity FROM products").WithArgs(id).WillReturnRows(sqlmock.NewRows([]string{"quantity"}).AddRow(5))
	execOK(m, "UPDATE products SET quantity=quantity-")
	execOK(m, "INSERT INTO reservation_items")
	expectOutbox(m)
	m.ExpectCommit()
	if ids, err := r.Reserve(ctx, e); err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	m.ExpectBegin()
	m.ExpectExec("INSERT INTO reservations").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectCommit()
	if _, err := r.Reserve(ctx, e); err != nil {
		t.Fatal(err)
	}
	m.ExpectBegin()
	execOK(m, "INSERT INTO reservations")
	m.ExpectQuery("SELECT quantity FROM products").WillReturnRows(sqlmock.NewRows([]string{"quantity"}).AddRow(1))
	execOK(m, "UPDATE reservations SET status=")
	expectOutbox(m)
	m.ExpectCommit()
	if ids, err := r.Reserve(ctx, e); err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	m.ExpectBegin()
	execOK(m, "INSERT INTO reservations")
	m.ExpectQuery("SELECT quantity FROM products").WillReturnError(errors.New("db"))
	m.ExpectRollback()
	if _, err := r.Reserve(ctx, e); err == nil {
		t.Fatal("expected error")
	}
}
func TestRelease(t *testing.T) {
	db, m := mockDB(t)
	r := Products{DB: db}
	ctx := context.Background()
	id := domain.NewID()
	e := domain.NewEvent(domain.OrderCancelled, domain.NewID(), nil, "")
	m.ExpectBegin()
	m.ExpectQuery("SELECT status FROM reservations").WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(domain.Reserved))
	m.ExpectQuery("SELECT product_id,quantity FROM reservation_items").WillReturnRows(reservationRows(id))
	execOK(m, `UPDATE products SET quantity=quantity\+`)
	execOK(m, "UPDATE reservations SET status=")
	m.ExpectCommit()
	if ids, err := r.Release(ctx, e); err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT status FROM reservations").WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(domain.Released))
	m.ExpectQuery("SELECT product_id,quantity FROM reservation_items").WillReturnRows(reservationRows(id))
	m.ExpectCommit()
	if _, err := r.Release(ctx, e); err != nil {
		t.Fatal(err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT status FROM reservations").WillReturnRows(sqlmock.NewRows([]string{"status"}).AddRow(domain.Rejected))
	m.ExpectCommit()
	if _, err := r.Release(ctx, e); err != nil {
		t.Fatal(err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT status FROM reservations").WillReturnError(sql.ErrNoRows)
	m.ExpectRollback()
	if _, err := r.Release(ctx, e); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
}
func TestOrders(t *testing.T) {
	db, m := mockDB(t)
	r := Orders{DB: db}
	ctx := context.Background()
	id, pid := domain.NewID(), domain.NewID()
	o := domain.Order{ID: id, CustomerName: "Alice", Status: domain.Pending, TotalCents: 200, Items: []domain.OrderItem{{Item: domain.Item{ProductID: pid, Quantity: 2}, PriceCents: 100}}}
	e := domain.NewEvent(domain.OrderCreated, id, nil, "")
	m.ExpectBegin()
	m.ExpectQuery("INSERT INTO orders").WillReturnRows(orderRows(id, domain.Pending))
	execOK(m, "INSERT INTO order_items")
	expectOutbox(m)
	m.ExpectCommit()
	if _, err := r.Create(ctx, o, e); err != nil {
		t.Fatal(err)
	}
	m.ExpectQuery("SELECT .* FROM orders WHERE id=").WillReturnRows(orderRows(id, domain.Pending))
	m.ExpectQuery("SELECT product_id,quantity,price_cents FROM order_items").WillReturnRows(orderItemRows(pid))
	if got, err := r.Get(ctx, id); err != nil || len(got.Items) != 1 {
		t.Fatal(got, err)
	}
	m.ExpectQuery("SELECT .* FROM orders ORDER BY").WillReturnRows(orderRows(id, domain.Pending))
	m.ExpectQuery("SELECT product_id,quantity,price_cents FROM order_items").WillReturnRows(orderItemRows(pid))
	if got, err := r.List(ctx); err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT status,reason,product_reserved,pickup_reserved").WithArgs(id).WillReturnRows(sqlmock.NewRows([]string{"status", "reason", "product_reserved", "pickup_reserved", "requires_pickup"}).AddRow(domain.Pending, "", false, false, false))
	execOK(m, "UPDATE orders SET status=").WithArgs(id, domain.Confirmed, "", true, false)
	expectOutbox(m)
	m.ExpectCommit()
	if err := r.ApplyResult(ctx, domain.NewEvent(domain.ProductReserved, id, nil, "")); err != nil {
		t.Fatal(err)
	}
	cancel := domain.NewEvent(domain.OrderCancelled, id, nil, "")
	m.ExpectBegin()
	m.ExpectQuery("SELECT .* FROM orders WHERE id=.* FOR UPDATE").WillReturnRows(orderRows(id, domain.Pending))
	m.ExpectRollback()
	if _, err := r.Cancel(ctx, id, cancel); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT .* FROM orders WHERE id=.* FOR UPDATE").WillReturnRows(orderRows(id, domain.Confirmed))
	m.ExpectQuery("UPDATE orders SET status=").WillReturnRows(orderRows(id, domain.Cancelled))
	expectOutbox(m)
	m.ExpectQuery("SELECT product_id,quantity,price_cents FROM order_items").WillReturnRows(orderItemRows(pid))
	m.ExpectCommit()
	if got, err := r.Cancel(ctx, id, cancel); err != nil || got.Status != domain.Cancelled {
		t.Fatal(got, err)
	}
	m.ExpectBegin()
	m.ExpectQuery("SELECT .* FROM orders WHERE id=.* FOR UPDATE").WillReturnRows(orderRows(id, domain.Cancelled))
	m.ExpectQuery("SELECT product_id,quantity,price_cents FROM order_items").WillReturnRows(orderItemRows(pid))
	m.ExpectCommit()
	if _, err := r.Cancel(ctx, id, cancel); err != nil {
		t.Fatal(err)
	}
}
func TestCancelRequiresReservation(t *testing.T) {
	for _, status := range []string{domain.Pending, domain.Rejected} {
		t.Run(status, func(t *testing.T) {
			db, m := mockDB(t)
			id := domain.NewID()
			m.ExpectBegin()
			m.ExpectQuery("SELECT .* FROM orders WHERE id=.* FOR UPDATE").WithArgs(id).WillReturnRows(orderRows(id, status))
			m.ExpectRollback()
			if _, err := (Orders{DB: db}).Cancel(context.Background(), id, domain.NewEvent(domain.OrderCancelled, id, nil, "")); !errors.Is(err, domain.ErrConflict) {
				t.Fatal(err)
			}
		})
	}
}

func TestOutbox(t *testing.T) {
	db, m := mockDB(t)
	o := Outbox{DB: db}
	ctx := context.Background()
	m.ExpectQuery("SELECT id,order_id,payload FROM outbox").WillReturnRows(sqlmock.NewRows([]string{"id", "order_id", "payload"}))
	if got, err := o.Next(ctx); got != nil || err != nil {
		t.Fatal(got, err)
	}
	m.ExpectQuery("SELECT id,order_id,payload FROM outbox").WillReturnRows(sqlmock.NewRows([]string{"id", "order_id", "payload"}).AddRow(1, domain.NewID(), []byte(`{}`)))
	if got, err := o.Next(ctx); err != nil || got.ID != 1 {
		t.Fatal(got, err)
	}
	execOK(m, "UPDATE outbox SET published_at").WithArgs(int64(1))
	if err := o.MarkPublished(ctx, 1); err != nil {
		t.Fatal(err)
	}
}
