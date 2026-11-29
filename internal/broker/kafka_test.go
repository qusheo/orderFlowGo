package broker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"orderflow/internal/domain"
	"orderflow/internal/postgres"
)

type fakeOutbox struct {
	m      *postgres.OutboxMessage
	err    error
	marked int64
}

func (o *fakeOutbox) Next(context.Context) (*postgres.OutboxMessage, error) { return o.m, o.err }
func (o *fakeOutbox) MarkPublished(_ context.Context, id int64) error       { o.marked = id; return nil }

type fakeWriter struct {
	err      error
	messages []kafka.Message
}

func (w *fakeWriter) WriteMessages(_ context.Context, m ...kafka.Message) error {
	w.messages = append(w.messages, m...)
	return w.err
}
func TestPublisher(t *testing.T) {
	ctx := context.Background()
	o := &fakeOutbox{}
	w := &fakeWriter{}
	if ok, err := PublishOne(ctx, o, w); ok || err != nil {
		t.Fatal(ok, err)
	}
	o.m = &postgres.OutboxMessage{ID: 1, Key: "id", Payload: []byte("data")}
	w.err = errors.New("offline")
	if ok, err := PublishOne(ctx, o, w); ok || err == nil || o.marked != 0 {
		t.Fatal(ok, err)
	}
	w.err = nil
	if ok, err := PublishOne(ctx, o, w); !ok || err != nil || o.marked != 1 || string(w.messages[1].Key) != "id" {
		t.Fatal(ok, err)
	}
	o.err = errors.New("db")
	if _, err := PublishOne(ctx, o, w); err == nil {
		t.Fatal("db error")
	}
}
func TestDecodeAndWait(t *testing.T) {
	e := domain.NewEvent(domain.ProductReserved, domain.NewID(), nil, "")
	data, _ := json.Marshal(e)
	if got, err := DecodeEvent(data); err != nil || got.ID != e.ID {
		t.Fatal(got, err)
	}
	if _, err := DecodeEvent([]byte("bad")); err == nil {
		t.Fatal("bad json")
	}
	if _, err := DecodeEvent([]byte(`{}`)); err == nil {
		t.Fatal("bad event")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if wait(ctx, time.Hour) {
		t.Fatal("cancelled")
	}
	if !wait(context.Background(), time.Millisecond) {
		t.Fatal("timer")
	}
}
