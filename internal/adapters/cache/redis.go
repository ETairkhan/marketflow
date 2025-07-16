package cache

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"marketflow/internal/domain"
)

type RedisAdapter struct {
	client *redis.Client
	logger *slog.Logger
}

func NewRedisAdapter(client *redis.Client, logger *slog.Logger) *RedisAdapter {
	return &RedisAdapter{client: client, logger: logger}
}

func (r *RedisAdapter) SavePrice(ctx context.Context, update domain.PriceUpdate) error {
	key := fmt.Sprintf("%s:%s:latest", update.Exchange, update.Pair)
	if err := r.client.Set(ctx, key, update.Price, 0).Err(); err != nil {
		r.logger.Error("Failed to save price to Redis", "error", err, "exchange", update.Exchange, "pair", update.Pair)
		return err
	}

	priceKey := fmt.Sprintf("%s:%s:prices", update.Exchange, update.Pair)
	if err := r.client.ZAdd(ctx, priceKey, redis.Z{
		Score:  float64(update.Timestamp.Unix()),
		Member: update.Price,
	}).Err(); err != nil {
		r.logger.Error("Failed to save price history to Redis", "error", err, "exchange", update.Exchange, "pair", update.Pair)
		return err
	}
	if err := r.client.Expire(ctx, priceKey, 60*time.Second).Err(); err != nil {
		r.logger.Error("Failed to set TTL for price history", "error", err, "exchange", update.Exchange, "pair", update.Pair)
		return err
	}
	return nil
}

func (r *RedisAdapter) GetLatestPrice(ctx context.Context, exchange, pair string) (float64, error) {
	key := fmt.Sprintf("%s:%s:latest", exchange, pair)
	price, err := r.client.Get(ctx, key).Float64()
	if err == redis.Nil {
		return 0, fmt.Errorf("no price found for %s:%s", exchange, pair)
	} else if err != nil {
		r.logger.Error("Failed to get latest price from Redis", "error", err, "exchange", exchange, "pair", pair)
		return 0, err
	}
	return price, nil
}

func (r *RedisAdapter) GetPriceHistory(ctx context.Context, exchange, pair string, duration time.Duration) ([]float64, error) {
	key := fmt.Sprintf("%s:%s:prices", exchange, pair)
	minScore := float64(time.Now().Add(-duration).Unix())
	prices, err := r.client.ZRangeByScore(ctx, key, &redis.ZRangeBy{
		Min: fmt.Sprintf("%f", minScore),
		Max: "+inf",
	}).Result()
	if err != nil {
		r.logger.Error("Failed to get price history from Redis", "error", err, "exchange", exchange, "pair", pair)
		return nil, err
	}
	var priceSlice []float64
	for _, p := range prices {
		price, err := strconv.ParseFloat(p, 64)
		if err != nil {
			r.logger.Error("Failed to parse price", "error", err, "exchange", exchange, "pair", pair)
			continue
		}
		priceSlice = append(priceSlice, price)
	}
	return priceSlice, nil
}
