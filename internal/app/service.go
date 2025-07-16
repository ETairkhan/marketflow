package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/storage"
	"marketflow/internal/domain"
)

type Service struct {
	cache  *cache.RedisAdapter
	store  *storage.PostgresAdapter
	logger *slog.Logger
	mode   string
	mu     sync.RWMutex
}

func NewService(cache *cache.RedisAdapter, store *storage.PostgresAdapter, logger *slog.Logger) *Service {
	return &Service{cache: cache, store: store, logger: logger, mode: "live"}
}

func (s *Service) SetMode(mode string) {
	s.mu.Lock()
	s.mode = mode
	s.mu.Unlock()
}

func (s *Service) GetMode() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mode
}

func (s *Service) ProcessPriceUpdate(ctx context.Context, update domain.PriceUpdate) error {
	if err := s.cache.SavePrice(ctx, update); err != nil {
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
	aggregates, err := s.store.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, nil
	}
	maxPrice := aggregates[0].MaxPrice
	for _, agg := range aggregates[1:] {
		if agg.MaxPrice > maxPrice {
			maxPrice = agg.MaxPrice
		}
	}
	return maxPrice, nil
}

func (s *Service) GetLowestPrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	aggregates, err := s.store.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, nil
	}
	minPrice := aggregates[0].MinPrice
	for _, agg := range aggregates[1:] {
		if agg.MinPrice < minPrice {
			minPrice = agg.MinPrice
		}
	}
	return minPrice, nil
}

func (s *Service) GetAveragePrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	aggregates, err := s.store.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, nil
	}
	var sum float64
	for _, agg := range aggregates {
		sum += agg.AveragePrice
	}
	return sum / float64(len(aggregates)), nil
}
