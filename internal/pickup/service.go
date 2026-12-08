package pickup

import (
	"context"
	"time"

	"orderflow/internal/domain"
)

type Repository interface {
	Create(context.Context, domain.PickupSlot) (domain.PickupSlot, error)
	Get(context.Context, string) (domain.PickupSlot, error)
	List(context.Context) ([]domain.PickupSlot, error)
	SetCapacity(context.Context, string, int) (domain.PickupSlot, error)
	Reserve(context.Context, domain.Event) error
	Release(context.Context, string) error
	Complete(context.Context, string) (domain.PickupReservation, error)
	Confirm(context.Context, string) error
}

type Service struct{ repo Repository }

func New(repo Repository) *Service { return &Service{repo: repo} }

func (s *Service) Create(ctx context.Context, input domain.CreateSlot) (domain.PickupSlot, error) {
	if err := domain.ValidateSlot(input, time.Now()); err != nil {
		return domain.PickupSlot{}, err
	}
	return s.repo.Create(ctx, domain.PickupSlot{ID: domain.NewID(), CreateSlot: input})
}

func (s *Service) Get(ctx context.Context, id string) (domain.PickupSlot, error) {
	if !domain.ValidID(id) {
		return domain.PickupSlot{}, domain.ErrInvalid
	}
	return s.repo.Get(ctx, id)
}

func (s *Service) List(ctx context.Context) ([]domain.PickupSlot, error) { return s.repo.List(ctx) }

func (s *Service) SetCapacity(ctx context.Context, id string, capacity int) (domain.PickupSlot, error) {
	if !domain.ValidID(id) || capacity <= 0 || capacity > domain.MaxSlotCapacity {
		return domain.PickupSlot{}, domain.ErrInvalid
	}
	return s.repo.SetCapacity(ctx, id, capacity)
}

func (s *Service) CheckSlotAvailability(ctx context.Context, id string) error {
	slot, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if !slot.StartAt.After(time.Now()) || slot.Available <= 0 {
		return domain.ErrSlotUnavailable
	}
	return nil
}

func (s *Service) Complete(ctx context.Context, orderID string) (domain.PickupReservation, error) {
	if !domain.ValidID(orderID) {
		return domain.PickupReservation{}, domain.ErrInvalid
	}
	return s.repo.Complete(ctx, orderID)
}

func (s *Service) CancelReservation(ctx context.Context, orderID string) error {
	if !domain.ValidID(orderID) {
		return domain.ErrInvalid
	}
	return s.repo.Release(ctx, orderID)
}

func (s *Service) HandleEvent(ctx context.Context, e domain.Event) error {
	if err := domain.ValidateEvent(e); err != nil {
		return err
	}
	switch e.Type {
	case domain.OrderCreated:
		if !domain.ValidID(e.PickupSlotID) {
			return domain.ErrInvalid
		}
		return s.repo.Reserve(ctx, e)
	case domain.OrderCancelled:
		return s.repo.Release(ctx, e.OrderID)
	case domain.OrderConfirmed:
		return s.repo.Confirm(ctx, e.OrderID)
	default:
		return domain.ErrInvalid
	}
}
