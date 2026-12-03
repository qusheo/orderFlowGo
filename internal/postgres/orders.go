package postgres

import (
	"context"
	"database/sql"

	"orderflow/internal/domain"
	"orderflow/internal/order"
)

type Orders struct{ DB *sql.DB }

const orderColumns = `id,customer_name,status,total_cents,reason,created_at,updated_at`

// scanOrder считывает основные поля заказа
func scanOrder(row scanner) (domain.Order, error) {
	var o domain.Order
	err := row.Scan(&o.ID, &o.CustomerName, &o.Status, &o.TotalCents, &o.Reason, &o.CreatedAt, &o.UpdatedAt)
	return o, mapError(err)
}

// loadItems загружает позиции заказа из его собственной базы
func loadItems(ctx context.Context, q querier, id string) ([]domain.OrderItem, error) {
	rows, err := q.QueryContext(ctx, `SELECT product_id,quantity,price_cents FROM order_items WHERE order_id=$1 ORDER BY product_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []domain.OrderItem{}
	for rows.Next() {
		var i domain.OrderItem
		if err = rows.Scan(&i.ProductID, &i.Quantity, &i.PriceCents); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}

// Create сохраняет заказ, позиции и событие создания в одной транзакции
func (r Orders) Create(ctx context.Context, o domain.Order, e domain.Event) (domain.Order, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return domain.Order{}, err
	}
	defer tx.Rollback()
	saved, err := scanOrder(tx.QueryRowContext(ctx, `INSERT INTO orders(id,customer_name,status,total_cents) VALUES ($1,$2,$3,$4) RETURNING `+orderColumns, o.ID, o.CustomerName, o.Status, o.TotalCents))
	if err != nil {
		return saved, err
	}
	for _, i := range o.Items {
		if _, err = tx.ExecContext(ctx, `INSERT INTO order_items(order_id,product_id,quantity,price_cents) VALUES ($1,$2,$3,$4)`, o.ID, i.ProductID, i.Quantity, i.PriceCents); err != nil {
			return domain.Order{}, err
		}
	}
	if err = enqueue(ctx, tx, e); err != nil {
		return domain.Order{}, err
	}
	saved.Items = o.Items
	return saved, tx.Commit()
}

// Get возвращает заказ вместе с позициями
func (r Orders) Get(ctx context.Context, id string) (domain.Order, error) {
	o, err := scanOrder(r.DB.QueryRowContext(ctx, `SELECT `+orderColumns+` FROM orders WHERE id=$1`, id))
	if err != nil {
		return o, err
	}
	o.Items, err = loadItems(ctx, r.DB, id)
	return o, err
}

// List читает заказы и позиции, закрывая первый курсор до дополнительных запросов
func (r Orders) List(ctx context.Context) ([]domain.Order, error) {
	rows, err := r.DB.QueryContext(ctx, `SELECT `+orderColumns+` FROM orders ORDER BY created_at DESC,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.Order{}
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, o)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for i := range result {
		result[i].Items, err = loadItems(ctx, r.DB, result[i].ID)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// Cancel меняет статус только подтверждённого заказа и сохраняет событие отмены
func (r Orders) Cancel(ctx context.Context, id string, e domain.Event) (domain.Order, error) {
	return r.finishConfirmed(ctx, id, domain.Cancelled, &e)
}

func (r Orders) Complete(ctx context.Context, id string) (domain.Order, error) {
	return r.finishConfirmed(ctx, id, domain.Completed, nil)
}

func (r Orders) finishConfirmed(ctx context.Context, id, status string, event *domain.Event) (domain.Order, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return domain.Order{}, err
	}
	defer tx.Rollback()
	o, err := scanOrder(tx.QueryRowContext(ctx, `SELECT `+orderColumns+` FROM orders WHERE id=$1 FOR UPDATE`, id))
	if err != nil {
		return o, err
	}
	if o.Status != domain.Confirmed && o.Status != status {
		return o, domain.ErrConflict
	}
	if o.Status == domain.Confirmed {
		o, err = scanOrder(tx.QueryRowContext(ctx, `UPDATE orders SET status=$2,updated_at=now() WHERE id=$1 RETURNING `+orderColumns, id, status))
		if err != nil {
			return o, err
		}
		if event != nil {
			if err = enqueue(ctx, tx, *event); err != nil {
				return o, err
			}
		}
	}
	o.Items, err = loadItems(ctx, tx, id)
	if err != nil {
		return o, err
	}
	return o, tx.Commit()
}

// ApplyResult меняет только ожидающий заказ, не перезаписывая финальный статус при дублях
func (r Orders) ApplyResult(ctx context.Context, e domain.Event) error {
	status, err := order.ResultStatus(e.Type)
	if err != nil {
		return err
	}
	_, err = r.DB.ExecContext(ctx, `UPDATE orders SET status=$2,reason=$3,updated_at=now() WHERE id=$1 AND status=$4`, e.OrderID, status, e.Reason, domain.Pending)
	return err
}
