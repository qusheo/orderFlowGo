package order

import "orderflow/internal/domain"

type ReservationState struct {
	Status          string
	Reason          string
	ProductReserved bool
	PickupReserved  bool
	RequiresPickup  bool
}

// ApplyReservationResult возвращает новое состояние и событие продолжения Saga.
// Повторные и запоздавшие результаты не меняют терминальный статус.
func ApplyReservationResult(state ReservationState, event domain.Event) (ReservationState, string, error) {
	switch event.Type {
	case domain.PickupCompleted:
		if state.Status == domain.Confirmed {
			state.Status = domain.Completed
		}
	case domain.PickupCancelled:
		if state.Status == domain.Confirmed {
			state.Status = domain.Cancelled
			return state, domain.OrderCancelled, nil
		}
	case domain.ProductReservationFailed, domain.PickupReservationFailed:
		if state.Status == domain.Pending {
			state.Status, state.Reason = domain.Rejected, event.Reason
			return state, domain.OrderCancelled, nil
		}
	case domain.ProductReserved, domain.PickupReserved:
		if state.Status != domain.Pending {
			return state, "", nil
		}
		if event.Type == domain.ProductReserved {
			state.ProductReserved = true
		} else {
			state.PickupReserved = true
		}
		if state.ProductReserved && (state.PickupReserved || !state.RequiresPickup) {
			state.Status = domain.Confirmed
			return state, domain.OrderConfirmed, nil
		}
	default:
		return state, "", domain.ErrInvalid
	}
	return state, "", nil
}
