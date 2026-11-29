package postgres

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"orderflow/internal/domain"
)

type Products struct{ DB *sql.DB }

const productColumns = `id,name,description,price_cents,quantity,created_at,updated_at`

// scanProduct преобразует строку SQL в модель товара
func scanProduct(row scanner) (domain.Product, error) {
	var p domain.Product
	err := row.Scan(&p.ID, &p.Name, &p.Description, &p.PriceCents, &p.Quantity, &p.CreatedAt, &p.UpdatedAt)
	return p, mapError(err)
}

// Create записывает новый товар и возвращает сохранённые данные
func (r Products) Create(ctx context.Context, p domain.Product) (domain.Product, error) {
	return scanProduct(r.DB.QueryRowContext(ctx, `INSERT INTO products(id,name,description,price_cents,quantity) VALUES ($1,$2,$3,$4,$5) RETURNING `+productColumns, p.ID, p.Name, p.Description, p.PriceCents, p.Quantity))
}

// Get читает активный товар из PostgreSQL
func (r Products) Get(ctx context.Context, id string) (domain.Product, error) {
	return scanProduct(r.DB.QueryRowContext(ctx, `SELECT `+productColumns+` FROM products WHERE id=$1 AND NOT archived`, id))
}

// List читает активные товары в порядке создания
func (r Products) List(ctx context.Context) ([]domain.Product, error) {
	rows, err := r.DB.QueryContext(ctx, `SELECT `+productColumns+` FROM products WHERE NOT archived ORDER BY created_at,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.Product{}
	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, p)
	}
	return result, rows.Err()
}

// Update изменяет карточку товара без изменения остатка
func (r Products) Update(ctx context.Context, id string, p domain.Product) (domain.Product, error) {
	return scanProduct(r.DB.QueryRowContext(ctx, `UPDATE products SET name=$2,description=$3,price_cents=$4,updated_at=now() WHERE id=$1 AND NOT archived RETURNING `+productColumns, id, p.Name, p.Description, p.PriceCents))
}

// SetStock устанавливает доступное для новых заказов количество
func (r Products) SetStock(ctx context.Context, id string, n int) (domain.Product, error) {
	return scanProduct(r.DB.QueryRowContext(ctx, `UPDATE products SET quantity=$2,updated_at=now() WHERE id=$1 AND NOT archived RETURNING `+productColumns, id, n))
}

// Delete архивирует товар, чтобы сохранить ссылки существующих резервов
func (r Products) Delete(ctx context.Context, id string) error {
	result, err := r.DB.ExecContext(ctx, `UPDATE products SET archived=true,updated_at=now() WHERE id=$1 AND NOT archived`, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return domain.ErrNotFound
	}
	return err
}

// sortedItems обеспечивает одинаковый порядок блокировки товаров в транзакциях
func sortedItems(items []domain.Item) []domain.Item {
	result := append([]domain.Item(nil), items...)
	sort.Slice(result, func(i, j int) bool { return result[i].ProductID < result[j].ProductID })
	return result
}

// available блокирует строки и проверяет все остатки до их изменения
func available(ctx context.Context, tx *sql.Tx, items []domain.Item) (bool, error) {
	for _, item := range items {
		var quantity int
		err := tx.QueryRowContext(ctx, `SELECT quantity FROM products WHERE id=$1 AND NOT archived FOR UPDATE`, item.ProductID).Scan(&quantity)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if quantity < item.Quantity {
			return false, nil
		}
	}
	return true, nil
}

// Reserve атомарно резервирует все позиции и сохраняет событие результата
// Возвращает идентификаторы для инвалидации кэша, повторное событие не списывает остаток
func (r Products) Reserve(ctx context.Context, e domain.Event) ([]string, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO reservations(order_id,status) VALUES ($1,$2) ON CONFLICT DO NOTHING`, e.OrderID, domain.Reserved)
	if err != nil {
		return nil, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return itemIDs(e.Items), tx.Commit()
	}
	items := sortedItems(e.Items)
	ok, err := available(ctx, tx, items)
	if err != nil {
		return nil, err
	}
	if !ok {
		if _, err = tx.ExecContext(ctx, `UPDATE reservations SET status=$2 WHERE order_id=$1`, e.OrderID, domain.Rejected); err != nil {
			return nil, err
		}
		if err = enqueue(ctx, tx, domain.NewEvent(domain.ProductReservationFailed, e.OrderID, nil, "insufficient stock")); err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	for _, item := range items {
		if _, err = tx.ExecContext(ctx, `UPDATE products SET quantity=quantity-$2,updated_at=now() WHERE id=$1`, item.ProductID, item.Quantity); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO reservation_items(order_id,product_id,quantity) VALUES ($1,$2,$3)`, e.OrderID, item.ProductID, item.Quantity); err != nil {
			return nil, err
		}
	}
	if err = enqueue(ctx, tx, domain.NewEvent(domain.ProductReserved, e.OrderID, nil, "")); err != nil {
		return nil, err
	}
	return itemIDs(items), tx.Commit()
}

// itemIDs собирает идентификаторы затронутых товаров
func itemIDs(items []domain.Item) []string {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ProductID)
	}
	return ids
}

// reservationItems читает состав резерва в порядке блокировки товаров
func reservationItems(ctx context.Context, tx *sql.Tx, id string) ([]domain.Item, error) {
	rows, err := tx.QueryContext(ctx, `SELECT product_id,quantity FROM reservation_items WHERE order_id=$1 ORDER BY product_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []domain.Item
	for rows.Next() {
		var item domain.Item
		if err = rows.Scan(&item.ProductID, &item.Quantity); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// Release возвращает товар на склад один раз, даже при повторной доставке сообщения
func (r Products) Release(ctx context.Context, e domain.Event) ([]string, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM reservations WHERE order_id=$1 FOR UPDATE`, e.OrderID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrConflict
	}
	if err != nil {
		return nil, err
	}
	if status == domain.Rejected {
		return nil, tx.Commit()
	}
	items, err := reservationItems(ctx, tx, e.OrderID)
	if err != nil {
		return nil, err
	}
	if status == domain.Released {
		return itemIDs(items), tx.Commit()
	}
	for _, item := range items {
		if _, err = tx.ExecContext(ctx, `UPDATE products SET quantity=quantity+$2,updated_at=now() WHERE id=$1`, item.ProductID, item.Quantity); err != nil {
			return nil, err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE reservations SET status=$2 WHERE order_id=$1`, e.OrderID, domain.Released); err != nil {
		return nil, err
	}
	return itemIDs(items), tx.Commit()
}
