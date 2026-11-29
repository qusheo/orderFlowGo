package cache

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"

	"orderflow/internal/domain"
)

const TTL = 5 * time.Minute
const prefix = "product:"

type Redis struct{ Client *redis.Client }

// New подключает клиент Redis к заданному адресу
func New(addr string) Redis {
	return Redis{Client: redis.NewClient(&redis.Options{Addr: addr, ReadTimeout: time.Second, WriteTimeout: time.Second, MaxRetries: 1})}
}

// Get возвращает десериализованный товар или ошибку при промахе кэша
func (r Redis) Get(ctx context.Context, id string) (domain.Product, error) {
	var p domain.Product
	b, err := r.Client.Get(ctx, prefix+id).Bytes()
	if err != nil {
		return p, err
	}
	err = json.Unmarshal(b, &p)
	return p, err
}

// Set сохраняет карточку товара на пять минут
func (r Redis) Set(ctx context.Context, p domain.Product) error {
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return r.Client.Set(ctx, prefix+p.ID, b, TTL).Err()
}

// Delete инвалидирует кэш товара после изменения данных
func (r Redis) Delete(ctx context.Context, id string) error {
	return r.Client.Del(ctx, prefix+id).Err()
}
