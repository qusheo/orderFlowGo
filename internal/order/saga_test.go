package order

import (
	"orderflow/internal/domain"
	"testing"
)

func TestSagaConfirmationAndCompensation(t *testing.T) {
	for _, first := range []string{domain.ProductReserved, domain.PickupReserved} {
		t.Run(first, func(t *testing.T) {
			state := ReservationState{Status: domain.Pending, RequiresPickup: true}
			next, event, err := ApplyReservationResult(state, domain.Event{Type: first})
			if err != nil || next.Status != domain.Pending || event != "" {
				t.Fatal(next, event, err)
			}
			duplicate, event, err := ApplyReservationResult(next, domain.Event{Type: first})
			if duplicate != next || event != "" || err != nil {
				t.Fatal(duplicate, event, err)
			}
			second := domain.ProductReserved
			failure := domain.ProductReservationFailed
			if first == domain.ProductReserved {
				second, failure = domain.PickupReserved, domain.PickupReservationFailed
			}
			confirmed, event, err := ApplyReservationResult(next, domain.Event{Type: second})
			if err != nil || confirmed.Status != domain.Confirmed || event != domain.OrderConfirmed {
				t.Fatal(confirmed, event, err)
			}
			rejected, event, err := ApplyReservationResult(next, domain.Event{Type: failure, Reason: "full"})
			if err != nil || rejected.Status != domain.Rejected || rejected.Reason != "full" || event != domain.OrderCancelled {
				t.Fatal(rejected, event, err)
			}
			late, event, err := ApplyReservationResult(rejected, domain.Event{Type: second})
			if err != nil || late != rejected || event != "" {
				t.Fatal(late, event, err)
			}
		})
	}
}

func TestSagaFailureBeforeSuccess(t *testing.T) {
	for _, failure := range []string{domain.ProductReservationFailed, domain.PickupReservationFailed} {
		state, event, err := ApplyReservationResult(ReservationState{Status: domain.Pending, RequiresPickup: true}, domain.Event{Type: failure})
		if err != nil || state.Status != domain.Rejected || event != domain.OrderCancelled {
			t.Fatal(state, event, err)
		}
		for _, kind := range []string{failure, domain.ProductReserved, domain.PickupReserved, domain.PickupCancelled} {
			next, event, err := ApplyReservationResult(state, domain.Event{Type: kind})
			if next != state || event != "" || err != nil {
				t.Fatal(next, event, err)
			}
		}
	}
}

func TestSagaCompletionAndCancellation(t *testing.T) {
	for _, status := range []string{domain.Pending, domain.Confirmed, domain.Cancelled, domain.Rejected, domain.Completed} {
		for _, kind := range []string{domain.PickupCompleted, domain.PickupCancelled} {
			state := ReservationState{Status: status, RequiresPickup: true}
			next, event, err := ApplyReservationResult(state, domain.Event{Type: kind})
			if err != nil {
				t.Fatal(err)
			}
			if status != domain.Confirmed {
				if next != state || event != "" {
					t.Fatal(next, event)
				}
			} else if kind == domain.PickupCompleted {
				if next.Status != domain.Completed || event != "" {
					t.Fatal(next, event)
				}
			} else if next.Status != domain.Cancelled || event != domain.OrderCancelled {
				t.Fatal(next, event)
			}
		}
	}
}
