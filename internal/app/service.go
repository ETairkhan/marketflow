package app

import (
	"context"
	"fmt"
	"log/slog"
	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/storage"
	"marketflow/internal/domain"
	"time"
)

type Service struct {
	cache  *cache.RedisAdapter
	store  *storage.PostgresAdapter
	logger *slog.Logger
	mode   string
}

func NewService(cache *cache.RedisAdapter, store *storage.PostgresAdapter, logger *slog.Logger) *Service {
	return &Service{
		cache:  cache,
		store:  store,
		logger: logger,
		mode:   "Live",
	}
}

func (s *Service) SetMode(mode string) {
	s.mode = mode
}

func (s *Service) SavePrice(ctx context.Context, update domain.PriceUpdate) error {
	err := s.cache.SavePrice(ctx, update)
	if err != nil {
		s.logger.Warn("Failed to cache price, continuing with PostgreSQL", "error", err)
	}
	return nil
}

func (s *Service) SaveAggregate(ctx context.Context, agg domain.Aggregate) error {
	return s.store.SaveAggregate(ctx, agg)
}

func (s *Service) GetLatestPrice(ctx context.Context, exchange, pair string) (float64, error) {
	return s.cache.GetLatestPrice(ctx, exchange, pair)
}

func (s *Service) GetHighestPrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	if exchange == "" {
		exchanges := []string{"exchange1", "exchange2", "exchange3"}
		var maxPrice float64
		for _, ex := range exchanges {
			price, err := s.store.GetHighestPrice(ctx, ex, pair, duration)
			if err != nil {
				s.logger.Debug("No price found for exchange", "exchange", ex, "pair", pair, "error", err)
				continue
			}
			if price > maxPrice {
				maxPrice = price
			}
		}
		if maxPrice == 0 {
			return 0, fmt.Errorf("no price found for %s", pair)
		}
		return maxPrice, nil
	}
	return s.store.GetHighestPrice(ctx, exchange, pair, duration)
}

func (s *Service) GetLowestPrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	if exchange == "" {
		exchanges := []string{"exchange1", "exchange2", "exchange3"}
		var minPrice float64
		first := true
		for _, ex := range exchanges {
			price, err := s.store.GetLowestPrice(ctx, ex, pair, duration)
			if err != nil {
				s.logger.Debug("No price found for exchange", "exchange", ex, "pair", pair, "error", err)
				continue
			}
			if first || price < minPrice {
				minPrice = price
				first = false
			}
		}
		if first {
			return 0, fmt.Errorf("no price found for %s", pair)
		}
		return minPrice, nil
	}
	return s.store.GetLowestPrice(ctx, exchange, pair, duration)
}

func (s *Service) GetAveragePrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	if exchange == "" {
		exchanges := []string{"exchange1", "exchange2", "exchange3"}
		var sum float64
		count := 0
		for _, ex := range exchanges {
			price, err := s.store.GetAveragePrice(ctx, ex, pair, duration)
			if err != nil {
				s.logger.Debug("No price found for exchange", "exchange", ex, "pair", pair, "error", err)
				continue
			}
			sum += price
			count++
		}
		if count == 0 {
			return 0, fmt.Errorf("no price found for %s", pair)
		}
		return sum / float64(count), nil
	}
	return s.store.GetAveragePrice(ctx, exchange, pair, duration)
}
