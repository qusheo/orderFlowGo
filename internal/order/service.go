package order

import (
	"context"
	"strings"

	"orderflow/internal/domain"
)

type Repository interface {
	Create(context.Context, domain.Order, domain.Event) (domain.Order, error)
	Get(context.Context, string) (domain.Order, error)
	List(context.Context) ([]domain.Order, error)
	Cancel(context.Context, string, domain.Event) (domain.Order, error)
	Complete(context.Context, string) (domain.Order, error)
	ApplyResult(context.Context, domain.Event) error
}
type Products interface {
	CheckAvailability(context.Context, []domain.Item) ([]domain.Product, error)
}
type Service struct {
	repo     Repository
	products Products
}

// New создаёт сервис заказов с репозиторием и клиентом товаров
func New(repo Repository, products Products) *Service {
	return &Service{repo: repo, products: products}
}

// Create проверяет позиции через gRPC, фиксирует цену и сохраняет заказ вместе с событием
func (s *Service) Create(ctx context.Context, input domain.CreateOrder) (domain.Order, error) {
	input.CustomerName = strings.TrimSpace(input.CustomerName)
	if input.CustomerName == "" || len([]rune(input.CustomerName)) > domain.MaxName {
		return domain.Order{}, domain.ErrInvalid
	}
	if err := domain.ValidateItems(input.Items); err != nil {
		return domain.Order{}, err
	}
	products, err := s.products.CheckAvailability(ctx, input.Items)
	if err != nil {
		return domain.Order{}, err
	}
	items, total, err := calculateItems(input.Items, products)
	if err != nil {
		return domain.Order{}, err
	}
	o := domain.Order{ID: domain.NewID(), CustomerName: input.CustomerName, Status: domain.Pending, TotalCents: total, Items: items}
	return s.repo.Create(ctx, o, domain.NewEvent(domain.OrderCreated, o.ID, input.Items, ""))
}

// calculateItems сопоставляет товары с позициями заказа и вычисляет сумму в копейках
func calculateItems(items []domain.Item, products []domain.Product) ([]domain.OrderItem, int64, error) {
	byID := make(map[string]domain.Product, len(products))
	for _, p := range products {
		byID[p.ID] = p
	}
	result := make([]domain.OrderItem, 0, len(items))
	var total int64
	for _, item := range items {
		p, ok := byID[item.ProductID]
		if !ok || p.Quantity < item.Quantity || p.PriceCents <= 0 || p.PriceCents > domain.MaxPrice {
			return nil, 0, domain.ErrUnavailable
		}
		total += p.PriceCents * int64(item.Quantity)
		result = append(result, domain.OrderItem{Item: item, PriceCents: p.PriceCents})
	}
	return result, total, nil
}

// Get возвращает заказ с его позициями
func (s *Service) Get(ctx context.Context, id string) (domain.Order, error) {
	if !domain.ValidID(id) {
		return domain.Order{}, domain.ErrInvalid
	}
	return s.repo.Get(ctx, id)
}

// List возвращает список заказов
func (s *Service) List(ctx context.Context) ([]domain.Order, error) { return s.repo.List(ctx) }

// Cancel отменяет подтверждённый заказ и записывает событие освобождения резерва
func (s *Service) Cancel(ctx context.Context, id string) (domain.Order, error) {
	if !domain.ValidID(id) {
		return domain.Order{}, domain.ErrInvalid
	}
	return s.repo.Cancel(ctx, id, domain.NewEvent(domain.OrderCancelled, id, nil, ""))
}

// Complete отмечает выдачу заказа покупателю
func (s *Service) Complete(ctx context.Context, id string) (domain.Order, error) {
	if !domain.ValidID(id) {
		return domain.Order{}, domain.ErrInvalid
	}
	return s.repo.Complete(ctx, id)
}

// HandleEvent применяет результат резервирования к ожидающему заказу
func (s *Service) HandleEvent(ctx context.Context, e domain.Event) error {
	if err := domain.ValidateEvent(e); err != nil {
		return err
	}
	switch e.Type {
	case domain.ProductReserved, domain.ProductReservationFailed:
		return s.repo.ApplyResult(ctx, e)
	default:
		return domain.ErrInvalid
	}
}

// ResultStatus переводит тип события резервирования в статус заказа
func ResultStatus(kind string) (string, error) {
	switch kind {
	case domain.ProductReserved:
		return domain.Confirmed, nil
	case domain.ProductReservationFailed:
		return domain.Rejected, nil
	default:
		return "", domain.ErrInvalid
	}
}
