package domain

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	Pending                  = "PENDING"
	Confirmed                = "CONFIRMED"
	Completed                = "COMPLETED"
	Rejected                 = "REJECTED"
	Cancelled                = "CANCELLED"
	Reserved                 = "RESERVED"
	Released                 = "RELEASED"
	OrderCreated             = "order.created"
	OrderCancelled           = "order.cancelled"
	ProductReserved          = "product.reserved"
	ProductReservationFailed = "product.reservation_failed"
	OrderTopic               = "order.events"
	ProductTopic             = "product.events"
	MaxQuantity              = 1_000_000
	MaxPrice                 = 1_000_000_000
	MaxItems                 = 100
	MaxName                  = 200
	MaxDescription           = 2000
)

var (
	ErrInvalid         = errors.New("invalid input")
	ErrNotFound        = errors.New("not found")
	ErrConflict        = errors.New("conflict")
	ErrUnavailable     = errors.New("product unavailable")
	ErrUpstream        = errors.New("product service unavailable")
	ErrSlotUnavailable = errors.New("pickup slot unavailable")
	ErrPickupUpstream  = errors.New("pickup service unavailable")
)

type Product struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	PriceCents  int64     `json:"price_cents"`
	Quantity    int       `json:"quantity"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type Item struct {
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}
type OrderItem struct {
	Item
	PriceCents int64 `json:"price_cents"`
}
type Order struct {
	PickupSlotID string      `json:"pickup_slot_id,omitempty"`
	ID           string      `json:"id"`
	CustomerName string      `json:"customer_name"`
	Status       string      `json:"status"`
	TotalCents   int64       `json:"total_cents"`
	Items        []OrderItem `json:"items"`
	Reason       string      `json:"reason,omitempty"`
	CreatedAt    time.Time   `json:"created_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
}
type CreateOrder struct {
	PickupSlotID string `json:"pickup_slot_id"`
	CustomerName string `json:"customer_name"`
	Items        []Item `json:"items"`
}
type Event struct {
	PickupSlotID string    `json:"pickup_slot_id,omitempty"`
	ID           string    `json:"event_id"`
	Type         string    `json:"event_type"`
	OrderID      string    `json:"order_id"`
	Items        []Item    `json:"items,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// NewID создаёт случайный UUID версии 4
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// ValidID проверяет формат UUID перед обращением к базе данных
func ValidID(id string) bool {
	if id != strings.ToLower(id) || len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return false
	}
	s := strings.ReplaceAll(id, "-", "")
	_, err := hex.DecodeString(s)
	return len(s) == 32 && err == nil
}

// ValidateProduct проверяет обязательные поля, цену и количество товара
func ValidateProduct(p Product) error {
	if strings.TrimSpace(p.Name) == "" || len([]rune(p.Name)) > MaxName || len([]rune(p.Description)) > MaxDescription || p.PriceCents <= 0 || p.PriceCents > MaxPrice || p.Quantity < 0 || p.Quantity > MaxQuantity {
		return ErrInvalid
	}
	return nil
}

// ValidateItems проверяет список товаров и запрещает повторяющиеся идентификаторы
func ValidateItems(items []Item) error {
	if len(items) == 0 || len(items) > MaxItems {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		if !ValidID(item.ProductID) || item.Quantity <= 0 || item.Quantity > MaxQuantity || seen[item.ProductID] {
			return ErrInvalid
		}
		seen[item.ProductID] = true
	}
	return nil
}

// NewEvent создаёт событие с уникальным идентификатором и временем публикации
func NewEvent(kind, orderID string, items []Item, reason string) Event {
	return Event{ID: NewID(), Type: kind, OrderID: orderID, Items: items, Reason: reason, CreatedAt: time.Now().UTC()}
}

// ValidateEvent проверяет структуру входящего сообщения Kafka
func ValidateEvent(e Event) error {
	if !ValidID(e.ID) || !ValidID(e.OrderID) {
		return ErrInvalid
	}
	switch e.Type {
	case OrderCreated:
		return ValidateItems(e.Items)
	case OrderCancelled, OrderConfirmed, ProductReserved, ProductReservationFailed, PickupReserved, PickupReservationFailed, PickupCompleted, PickupCancelled:
		return nil
	default:
		return ErrInvalid
	}
}
