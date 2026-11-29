package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	_ "github.com/jackc/pgx/v5/stdlib"

	"orderflow/internal/domain"
)

type scanner interface{ Scan(...any) error }
type querier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}
type OutboxMessage struct {
	ID      int64
	Key     string
	Payload []byte
}
type Outbox struct{ DB *sql.DB }

// Open открывает пул соединений PostgreSQL и проверяет доступность базы
func Open(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// mapError преобразует отсутствие строки в доменную ошибку
func mapError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrNotFound
	}
	return err
}

// enqueue сохраняет сообщение в той же транзакции, что и бизнес-операцию
func enqueue(ctx context.Context, tx *sql.Tx, e domain.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox(event_id,order_id,payload) VALUES ($1,$2,$3::jsonb)`, e.ID, e.OrderID, string(data))
	return err
}

// Next возвращает самое раннее неопубликованное сообщение или nil
func (o Outbox) Next(ctx context.Context) (*OutboxMessage, error) {
	var m OutboxMessage
	err := o.DB.QueryRowContext(ctx, `SELECT id,order_id,payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 1`).Scan(&m.ID, &m.Key, &m.Payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// MarkPublished отмечает сообщение отправленным после подтверждения Kafka
func (o Outbox) MarkPublished(ctx context.Context, id int64) error {
	_, err := o.DB.ExecContext(ctx, `UPDATE outbox SET published_at=now() WHERE id=$1`, id)
	return err
}
