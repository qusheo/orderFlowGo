package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"orderflow/internal/domain"
)

type Pickups struct{ DB *sql.DB }

const exclusionViolationCode = "23P01"

const slotColumns = `s.id,s.start_at,s.end_at,s.capacity,
	(SELECT count(*) FROM pickup_reservations r WHERE r.slot_id=s.id AND r.status IN ('RESERVED','COMPLETED'))`

func scanSlot(row scanner) (domain.PickupSlot, error) {
	var s domain.PickupSlot
	err := row.Scan(&s.ID, &s.StartAt, &s.EndAt, &s.Capacity, &s.Booked)
	s.Available = s.Capacity - s.Booked
	return s, mapError(err)
}

func (r Pickups) Create(ctx context.Context, s domain.PickupSlot) (domain.PickupSlot, error) {
	_, err := r.DB.ExecContext(ctx, `INSERT INTO pickup_slots(id,start_at,end_at,capacity) VALUES ($1,$2,$3,$4)`, s.ID, s.StartAt, s.EndAt, s.Capacity)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == exclusionViolationCode {
		return s, domain.ErrConflict
	}
	s.Available = s.Capacity
	return s, err
}

func (r Pickups) Get(ctx context.Context, id string) (domain.PickupSlot, error) {
	return scanSlot(r.DB.QueryRowContext(ctx, `SELECT `+slotColumns+` FROM pickup_slots s WHERE s.id=$1`, id))
}

// List возвращает будущие интервалы со свободными местами.
func (r Pickups) List(ctx context.Context) ([]domain.PickupSlot, error) {
	rows, err := r.DB.QueryContext(ctx, `SELECT `+slotColumns+` FROM pickup_slots s WHERE s.start_at>now() ORDER BY s.start_at,s.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.PickupSlot{}
	for rows.Next() {
		s, err := scanSlot(rows)
		if err != nil {
			return nil, err
		}
		if s.Available > 0 {
			result = append(result, s)
		}
	}
	return result, rows.Err()
}

// lockSlot отделён от подсчёта резервов: после ожидания блокировки нужен свежий snapshot.
func lockSlot(ctx context.Context, tx *sql.Tx, id string) error {
	var lockedID string
	return mapError(tx.QueryRowContext(ctx, `SELECT id FROM pickup_slots WHERE id=$1 FOR UPDATE`, id).Scan(&lockedID))
}

func (r Pickups) SetCapacity(ctx context.Context, id string, capacity int) (domain.PickupSlot, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return domain.PickupSlot{}, err
	}
	defer tx.Rollback()
	if err = lockSlot(ctx, tx, id); err != nil {
		return domain.PickupSlot{}, err
	}
	s, err := scanSlot(tx.QueryRowContext(ctx, `SELECT `+slotColumns+` FROM pickup_slots s WHERE s.id=$1`, id))
	if err != nil {
		return s, err
	}
	if capacity < s.Booked {
		return s, domain.ErrConflict
	}
	if _, err = tx.ExecContext(ctx, `UPDATE pickup_slots SET capacity=$2 WHERE id=$1`, id, capacity); err != nil {
		return s, err
	}
	s.Capacity, s.Available = capacity, capacity-s.Booked
	return s, tx.Commit()
}
