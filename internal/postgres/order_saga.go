package postgres

import (
	"context"
	"database/sql"
	"errors"

	"orderflow/internal/domain"
	"orderflow/internal/order"
)

// ApplyResult сериализует результаты обоих сервисов и атомарно сохраняет компенсацию.
func (r Orders) ApplyResult(ctx context.Context, e domain.Event) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current order.ReservationState
	err = tx.QueryRowContext(ctx, `SELECT status,reason,product_reserved,pickup_reserved,pickup_slot_id IS NOT NULL FROM orders WHERE id=$1 FOR UPDATE`, e.OrderID).Scan(&current.Status, &current.Reason, &current.ProductReserved, &current.PickupReserved, &current.RequiresPickup)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	next, kind, err := order.ApplyReservationResult(current, e)
	if err != nil {
		return err
	}
	if next != current {
		if _, err = tx.ExecContext(ctx, `UPDATE orders SET status=$2,reason=$3,product_reserved=$4,pickup_reserved=$5,updated_at=now() WHERE id=$1`, e.OrderID, next.Status, next.Reason, next.ProductReserved, next.PickupReserved); err != nil {
			return err
		}
	}
	if kind != "" {
		if err = enqueue(ctx, tx, domain.NewEvent(kind, e.OrderID, nil, next.Reason)); err != nil {
			return err
		}
	}
	return tx.Commit()
}
