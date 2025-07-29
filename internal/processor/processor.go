package processor

import (
	"context"
	"log/slog"
	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/storage"
	"marketflow/internal/domain"
	"sync"
	"time"
)

type Processor struct {
	exchanges []domain.Exchange
	cache     *cache.RedisAdapter
	store     *storage.PostgresAdapter
	logger    *slog.Logger
}

func NewProcessor(exchanges []domain.Exchange, cache *cache.RedisAdapter, store *storage.PostgresAdapter, logger *slog.Logger) *Processor {
	return &Processor{
		exchanges: exchanges,
		cache:     cache,
		store:     store,
		logger:    logger,
	}
}

func (p *Processor) Start(ctx context.Context) {
	priceChan := make(chan domain.PriceUpdate, 100)
	var wg sync.WaitGroup

	// Start exchange price fetchers (fan-out)
	for _, ex := range p.exchanges {
		wg.Add(1)
		go func(ex domain.Exchange) {
			defer wg.Done()
			ex.FetchPrices(ctx, priceChan)
		}(ex)
	}

	// Start worker pool (fan-out)
	for i := 0; i < len(p.exchanges)*5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for update := range priceChan {
				if err := p.cache.SavePrice(ctx, update); err != nil {
					p.logger.Warn("Failed to cache price", "error", err)
				}
			}
		}()
	}

	// Start price aggregator
	go p.aggregatePrices(ctx)

	// Wait for context cancellation
	<-ctx.Done()
	close(priceChan)
	wg.Wait()
}

func (p *Processor) aggregatePrices(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	pairs := []string{"BTCUSDT", "DOGEUSDT", "TONUSDT", "SOLUSDT", "ETHUSDT"}
	exchanges := []string{"exchange1", "exchange2", "exchange3"}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, pair := range pairs {
				for _, exchange := range exchanges {
					prices, err := p.cache.GetPriceHistory(ctx, exchange, pair, time.Minute)
					if err != nil {
						p.logger.Error("Failed to get price history", "error", err, "exchange", exchange, "pair", pair)
						continue
					}
					if len(prices) == 0 {
						continue
					}

					var sum, min, max float64
					sum = prices[0]
					min = prices[0]
					max = prices[0]
					for _, price := range prices[1:] {
						sum += price
						if price < min {
							min = price
						}
						if price > max {
							max = price
						}
					}
					avg := sum / float64(len(prices))

					agg := domain.Aggregate{
						Pair:         pair,
						Exchange:     exchange,
						Timestamp:    time.Now().Truncate(time.Minute),
						AveragePrice: avg,
						MinPrice:     min,
						MaxPrice:     max,
					}
					if err := p.store.SaveAggregate(ctx, agg); err != nil {
						p.logger.Error("Failed to save aggregate", "error", err, "exchange", exchange, "pair", pair)
					}
				}
			}
		}
	}
}
