package broker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"orderflow/internal/domain"
	"orderflow/internal/postgres"
)

const (
	PollInterval     = 300 * time.Millisecond
	RetryInterval    = time.Second
	OperationTimeout = 10 * time.Second
)

type EventHandler func(context.Context, domain.Event) error
type Outbox interface {
	Next(context.Context) (*postgres.OutboxMessage, error)
	MarkPublished(context.Context, int64) error
}
type Publisher interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

// NewWriter создаёт синхронного producer для фоновой публикации событий с подтверждением брокера
func NewWriter(addr, topic string) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(addr), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, WriteTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, BatchTimeout: 50 * time.Millisecond, MaxAttempts: 3}
}

// NewReader создаёт consumer с ручным подтверждением offset после обработки сообщения
func NewReader(addr, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{Brokers: []string{addr}, Topic: topic, GroupID: group, MinBytes: 1, MaxBytes: 1e6, StartOffset: kafka.FirstOffset})
}

// wait приостанавливает фоновый цикл, не мешая завершению приложения
func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// PublishOne публикует одно событие из outbox и отмечает его отправленным только после подтверждения Kafka
func PublishOne(ctx context.Context, outbox Outbox, writer Publisher) (bool, error) {
	m, err := outbox.Next(ctx)
	if err != nil || m == nil {
		return false, err
	}
	if err = writer.WriteMessages(ctx, kafka.Message{Key: []byte(m.Key), Value: m.Payload}); err != nil {
		return false, err
	}
	return true, outbox.MarkPublished(ctx, m.ID)
}

// RunPublisher отправляет сохранённые события независимо от HTTP-запросов
func RunPublisher(ctx context.Context, outbox Outbox, writer Publisher) {
	for ctx.Err() == nil {
		op, cancel := context.WithTimeout(ctx, OperationTimeout)
		sent, err := PublishOne(op, outbox, writer)
		cancel()
		if err != nil {
			log.Printf("outbox: %v", err)
			wait(ctx, RetryInterval)
		} else if !sent {
			wait(ctx, PollInterval)
		}
	}
}

// DecodeEvent десериализует и валидирует полученное сообщение
func DecodeEvent(data []byte) (domain.Event, error) {
	var e domain.Event
	if err := json.Unmarshal(data, &e); err != nil {
		return e, domain.ErrInvalid
	}
	return e, domain.ValidateEvent(e)
}

// RunConsumer получает сообщения, повторяет временные ошибки и подтверждает обработанные offset
func RunConsumer(ctx context.Context, reader *kafka.Reader, handler EventHandler) {
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("fetch: %v", err)
				wait(ctx, RetryInterval)
			}
			continue
		}
		event, err := DecodeEvent(msg.Value)
		if err == nil {
			for ctx.Err() == nil {
				op, cancel := context.WithTimeout(ctx, OperationTimeout)
				err = handler(op, event)
				cancel()
				if err == nil || errors.Is(err, domain.ErrInvalid) {
					break
				}
				log.Printf("event %s: %v", event.ID, err)
				wait(ctx, RetryInterval)
			}
		}
		if errors.Is(err, domain.ErrInvalid) {
			log.Printf("invalid event skipped: topic=%s offset=%d", msg.Topic, msg.Offset)
		}
		for ctx.Err() == nil {
			op, cancel := context.WithTimeout(ctx, OperationTimeout)
			err = reader.CommitMessages(op, msg)
			cancel()
			if err == nil {
				break
			}
			log.Printf("commit: %v", err)
			wait(ctx, RetryInterval)
		}
	}
}
