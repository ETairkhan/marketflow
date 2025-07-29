package cache

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"marketflow/internal/domain"
)

type RedisAdapter struct {
	client *redis.Client
	logger *slog.Logger
}

func NewRedisAdapter(client *redis.Client, logger *slog.Logger) *RedisAdapter {
	return &RedisAdapter{
		client: client,
		logger: logger,
	}
}

func (r *RedisAdapter) SavePrice(ctx context.Context, update domain.PriceUpdate) error {
	key := fmt.Sprintf("%s:%s:latest", update.Exchange, update.Pair)
	if err := r.client.Set(ctx, key, update.Price, time.Minute).Err(); err != nil {
		r.logger.Error("Failed to save price to Redis", "error", err, "exchange", update.Exchange, "pair", update.Pair)
		return err
	}

	historyKey := fmt.Sprintf("%s:%s:prices", update.Exchange, update.Pair)
	if err := r.client.ZAdd(ctx, historyKey, redis.Z{
		Score:  float64(update.Timestamp.Unix()),
		Member: update.Price,
	}).Err(); err != nil {
		r.logger.Error("Failed to save price history to Redis", "error", err, "exchange", update.Exchange, "pair", update.Pair)
		return err
	}

	// Clean up old prices (older than 1 minute)
	minScore := float64(time.Now().Add(-time.Minute).Unix())
	if err := r.client.ZRemRangeByScore(ctx, historyKey, "0", fmt.Sprintf("%f", minScore)).Err(); err != nil {
		r.logger.Warn("Failed to clean up old prices", "error", err, "key", historyKey)
	}

	return nil
}

func (r *RedisAdapter) GetLatestPrice(ctx context.Context, exchange, pair string) (float64, error) {
	if exchange == "" {
		exchanges := []string{"exchange1", "exchange2", "exchange3"}
		for _, ex := range exchanges {
			key := fmt.Sprintf("%s:%s:latest", ex, pair)
			price, err := r.client.Get(ctx, key).Float64()
			if err == nil {
				return price, nil
			}
			r.logger.Debug("No price found for key", "key", key, "error", err)
		}
		return 0, fmt.Errorf("no price found for %s", pair)
	}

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
	for _, priceStr := range prices {
		price, err := r.client.Get(ctx, priceStr).Float64()
		if err != nil {
			r.logger.Error("Failed to parse price", "error", err, "exchange", exchange, "pair", pair)
			continue
		}
		priceSlice = append(priceSlice, price)
	}
	return priceSlice, nil
}
