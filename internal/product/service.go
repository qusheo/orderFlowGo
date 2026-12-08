package product

import (
	"context"
	"errors"
	"strings"

	"orderflow/internal/domain"
)

// Repository описывает операции с товарами и атомарную обработку событий
type Repository interface {
	Create(context.Context, domain.Product) (domain.Product, error)
	Get(context.Context, string) (domain.Product, error)
	List(context.Context) ([]domain.Product, error)
	Update(context.Context, string, domain.Product) (domain.Product, error)
	SetStock(context.Context, string, int) (domain.Product, error)
	Delete(context.Context, string) error
	Reserve(context.Context, domain.Event) ([]string, error)
	Release(context.Context, domain.Event) ([]string, error)
}
type Cache interface {
	Get(context.Context, string) (domain.Product, error)
	Set(context.Context, domain.Product) error
	Delete(context.Context, string) error
}
type Service struct {
	repo  Repository
	cache Cache
}

// New создаёт сервис товаров с репозиторием и необязательным кэшем
func New(repo Repository, cache Cache) *Service { return &Service{repo: repo, cache: cache} }

// Create проверяет данные и сохраняет новый товар
func (s *Service) Create(ctx context.Context, p domain.Product) (domain.Product, error) {
	p.Name = strings.TrimSpace(p.Name)
	if err := domain.ValidateProduct(p); err != nil {
		return domain.Product{}, err
	}
	p.ID = domain.NewID()
	return s.repo.Create(ctx, p)
}

// Get возвращает товар из кэша или PostgreSQL при промахе
func (s *Service) Get(ctx context.Context, id string) (domain.Product, error) {
	if !domain.ValidID(id) {
		return domain.Product{}, domain.ErrInvalid
	}
	if s.cache != nil {
		if p, err := s.cache.Get(ctx, id); err == nil {
			return p, nil
		}
	}
	p, err := s.repo.Get(ctx, id)
	if err == nil && s.cache != nil {
		_ = s.cache.Set(ctx, p)
	}
	return p, err
}

// List возвращает все активные товары
func (s *Service) List(ctx context.Context) ([]domain.Product, error) { return s.repo.List(ctx) }

// Update изменяет описание и цену товара, остатки меняются отдельной операцией
func (s *Service) Update(ctx context.Context, id string, p domain.Product) (domain.Product, error) {
	p.Name = strings.TrimSpace(p.Name)
	p.Quantity = 0
	if !domain.ValidID(id) {
		return domain.Product{}, domain.ErrInvalid
	}
	if err := domain.ValidateProduct(p); err != nil {
		return domain.Product{}, err
	}
	result, err := s.repo.Update(ctx, id, p)
	if err == nil {
		s.invalidate(ctx, []string{id})
	}
	return result, err
}

// SetStock устанавливает доступный остаток и очищает кэш товара
func (s *Service) SetStock(ctx context.Context, id string, n int) (domain.Product, error) {
	if !domain.ValidID(id) || n < 0 || n > domain.MaxQuantity {
		return domain.Product{}, domain.ErrInvalid
	}
	p, err := s.repo.SetStock(ctx, id, n)
	if err == nil {
		s.invalidate(ctx, []string{id})
	}
	return p, err
}

// Delete скрывает товар из каталога, сохраняя данные для активных резервов
func (s *Service) Delete(ctx context.Context, id string) error {
	if !domain.ValidID(id) {
		return domain.ErrInvalid
	}
	err := s.repo.Delete(ctx, id)
	if err == nil {
		s.invalidate(ctx, []string{id})
	}
	return err
}

// CheckAvailability проверяет товары непосредственно в PostgreSQL, не создавая резерв
func (s *Service) CheckAvailability(ctx context.Context, items []domain.Item) ([]domain.Product, error) {
	if err := domain.ValidateItems(items); err != nil {
		return nil, err
	}
	products := make([]domain.Product, 0, len(items))
	for _, item := range items {
		p, err := s.repo.Get(ctx, item.ProductID)
		if errors.Is(err, domain.ErrNotFound) {
			return nil, domain.ErrUnavailable
		}
		if err != nil {
			return nil, err
		}
		if p.Quantity < item.Quantity {
			return nil, domain.ErrUnavailable
		}
		products = append(products, p)
	}
	return products, nil
}

// HandleEvent резервирует или освобождает товары по сообщению Kafka
func (s *Service) HandleEvent(ctx context.Context, e domain.Event) error {
	if err := domain.ValidateEvent(e); err != nil {
		return err
	}
	var ids []string
	var err error
	switch e.Type {
	case domain.OrderCreated:
		ids, err = s.repo.Reserve(ctx, e)
	case domain.OrderCancelled:
		ids, err = s.repo.Release(ctx, e)
	case domain.OrderConfirmed:
		return nil
	default:
		return domain.ErrInvalid
	}
	if err == nil {
		s.invalidate(ctx, ids)
	}
	return err
}

// invalidate удаляет изменённые товары из кэша, недоступность Redis не блокирует БД
func (s *Service) invalidate(ctx context.Context, ids []string) {
	if s.cache == nil {
		return
	}
	for _, id := range ids {
		_ = s.cache.Delete(ctx, id)
	}
}
