package domain

import "time"

const (
	OrderConfirmed          = "order.confirmed"
	PickupCancelled         = "pickup.cancelled"
	PickupReserved          = "pickup.reserved"
	PickupReservationFailed = "pickup.reservation_failed"
	PickupCompleted         = "pickup.completed"
	PickupTopic             = "pickup.events"
	MaxSlotCapacity         = 1_000_000
)

type CreateSlot struct {
	StartAt  time.Time `json:"start_at"`
	EndAt    time.Time `json:"end_at"`
	Capacity int       `json:"capacity"`
}

type PickupSlot struct {
	ID string `json:"id"`
	CreateSlot
	Booked    int `json:"booked"`
	Available int `json:"available"`
}

type PickupReservation struct {
	ID          string     `json:"id"`
	OrderID     string     `json:"order_id"`
	SlotID      string     `json:"slot_id"`
	Status      string     `json:"status"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

func ValidateSlot(s CreateSlot, now time.Time) error {
	if !s.StartAt.After(now) || !s.EndAt.After(s.StartAt) || s.Capacity <= 0 || s.Capacity > MaxSlotCapacity {
		return ErrInvalid
	}
	return nil
}
