package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"orderflow/internal/domain"
)

const reservationColumns = `id,order_id,COALESCE(slot_id::text,''),status,completed_at`

func scanPickupReservation(row scanner) (domain.PickupReservation, error) {
	var r domain.PickupReservation
	err := row.Scan(&r.ID, &r.OrderID, &r.SlotID, &r.Status, &r.CompletedAt)
	return r, mapError(err)
}

// Reserve сначала захватывает уникальный order_id, затем блокирует вместимость интервала.
func (r Pickups) Reserve(ctx context.Context, e domain.Event) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO pickup_reservations(id,order_id,status) VALUES ($1,$2,$3) ON CONFLICT (order_id) DO NOTHING`, domain.NewID(), e.OrderID, domain.Rejected)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return tx.Commit()
	}
	ok, err := slotAvailable(ctx, tx, e.PickupSlotID)
	if err != nil {
		return err
	}
	if err = savePickupResult(ctx, tx, e, ok); err != nil {
		return err
	}
	return tx.Commit()
}

func slotAvailable(ctx context.Context, tx *sql.Tx, slotID string) (bool, error) {
	if err := lockSlot(ctx, tx, slotID); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	s, err := scanSlot(tx.QueryRowContext(ctx, `SELECT `+slotColumns+` FROM pickup_slots s WHERE s.id=$1`, slotID))
	if err != nil {
		return false, err
	}
	return s.StartAt.After(time.Now()) && s.Available > 0, nil
}

func savePickupResult(ctx context.Context, tx *sql.Tx, e domain.Event, available bool) error {
	kind, reason := domain.PickupReservationFailed, "pickup slot unavailable"
	if available {
		if _, err := tx.ExecContext(ctx, `UPDATE pickup_reservations SET slot_id=$2,status=$3 WHERE order_id=$1`, e.OrderID, e.PickupSlotID, domain.Reserved); err != nil {
			return err
		}
		kind, reason = domain.PickupReserved, ""
	}
	result := domain.NewEvent(kind, e.OrderID, nil, reason)
	result.PickupSlotID = e.PickupSlotID
	return enqueue(ctx, tx, result)
}

// Release сохраняет tombstone даже до order.created, исключая позднее резервирование.
func (r Pickups) Release(ctx context.Context, orderID string) error {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO pickup_reservations(id,order_id,status) VALUES ($1,$2,$3) ON CONFLICT (order_id) DO NOTHING`, domain.NewID(), orderID, domain.Released); err != nil {
		return err
	}
	reservation, err := scanPickupReservation(tx.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM pickup_reservations WHERE order_id=$1 FOR UPDATE`, orderID))
	if err != nil {
		return err
	}
	if reservation.Status == domain.Completed {
		return domain.ErrConflict
	}
	if reservation.Status == domain.Reserved {
		if err = lockSlot(ctx, tx, reservation.SlotID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE pickup_reservations SET status=$2 WHERE order_id=$1`, orderID, domain.Released); err != nil {
			return err
		}
		// Событие завершит отмену даже при потере gRPC-ответа или сбое Order DB.
		if err = enqueue(ctx, tx, domain.NewEvent(domain.PickupCancelled, orderID, nil, "")); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r Pickups) Confirm(ctx context.Context, orderID string) error {
	_, err := r.DB.ExecContext(ctx, `UPDATE pickup_reservations SET order_confirmed=true WHERE order_id=$1 AND status=$2`, orderID, domain.Reserved)
	return err
}

// Complete сериализуется с отменой на одной строке резерва.
func (r Pickups) Complete(ctx context.Context, orderID string) (domain.PickupReservation, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return domain.PickupReservation{}, err
	}
	defer tx.Rollback()
	reservation, err := scanPickupReservation(tx.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM pickup_reservations WHERE order_id=$1 FOR UPDATE`, orderID))
	if err != nil {
		return reservation, err
	}
	if reservation.Status == domain.Completed {
		return reservation, tx.Commit()
	}
	if reservation.Status != domain.Reserved {
		return reservation, domain.ErrConflict
	}
	var confirmed bool
	if err = tx.QueryRowContext(ctx, `SELECT order_confirmed FROM pickup_reservations WHERE order_id=$1`, orderID).Scan(&confirmed); err != nil {
		return reservation, err
	}
	if !confirmed {
		return reservation, domain.ErrConflict
	}
	reservation, err = scanPickupReservation(tx.QueryRowContext(ctx, `UPDATE pickup_reservations SET status=$2,completed_at=now() WHERE order_id=$1 RETURNING `+reservationColumns, orderID, domain.Completed))
	if err != nil {
		return reservation, err
	}
	if err = enqueue(ctx, tx, domain.NewEvent(domain.PickupCompleted, orderID, nil, "")); err != nil {
		return reservation, err
	}
	return reservation, tx.Commit()
}
