package storage

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"marketflow/internal/domain"

	_ "github.com/lib/pq"
)

type PostgresAdapter struct {
	db     *sql.DB
	logger *slog.Logger
}

func NewPostgresDB(ctx context.Context, cfg domain.PostgresConfig) (*sql.DB, error) {
	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database)
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open PostgreSQL connection: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping PostgreSQL: %v", err)
	}
	return db, nil
}

func NewPostgresAdapter(db *sql.DB, logger *slog.Logger) *PostgresAdapter {
	return &PostgresAdapter{db: db, logger: logger}
}

func (p *PostgresAdapter) SaveAggregate(ctx context.Context, agg domain.Aggregate) error {
	_, err := p.db.ExecContext(ctx,
		"INSERT INTO market_data (pair_name, exchange, timestamp, average_price, min_price, max_price) VALUES ($1, $2, $3, $4, $5, $6)",
		agg.Pair, agg.Exchange, agg.Timestamp, agg.AveragePrice, agg.MinPrice, agg.MaxPrice)
	if err != nil {
		p.logger.Error("Failed to save aggregate to PostgreSQL", "error", err, "exchange", agg.Exchange, "pair", agg.Pair)
		return fmt.Errorf("failed to save aggregate: %v", err)
	}
	return nil
}

func (p *PostgresAdapter) GetAggregates(ctx context.Context, exchange, pair string, duration time.Duration) ([]domain.Aggregate, error) {
	query := "SELECT pair_name, exchange, timestamp, average_price, min_price, max_price FROM market_data WHERE pair_name = $1 AND timestamp > $2"
	args := []interface{}{pair, time.Now().Add(-duration)}
	if exchange != "" {
		query += " AND exchange = $3"
		args = append(args, exchange)
	}
	query += " ORDER BY timestamp DESC"

	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		p.logger.Error("Failed to query aggregates", "error", err, "exchange", exchange, "pair", pair)
		return nil, fmt.Errorf("failed to query aggregates: %v", err)
	}
	defer rows.Close()

	var aggregates []domain.Aggregate
	for rows.Next() {
		var agg domain.Aggregate
		if err := rows.Scan(&agg.Pair, &agg.Exchange, &agg.Timestamp, &agg.AveragePrice, &agg.MinPrice, &agg.MaxPrice); err != nil {
			p.logger.Error("Failed to scan aggregate", "error", err)
			return nil, fmt.Errorf("failed to scan aggregate: %v", err)
		}
		aggregates = append(aggregates, agg)
	}
	if err := rows.Err(); err != nil {
		p.logger.Error("Rows error", "error", err)
		return nil, fmt.Errorf("rows error: %v", err)
	}
	return aggregates, nil
}

func (p *PostgresAdapter) GetHighestPrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	aggregates, err := p.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, fmt.Errorf("no price found for %s:%s", exchange, pair)
	}

	var maxPrice float64
	for i, agg := range aggregates {
		if i == 0 || agg.MaxPrice > maxPrice {
			maxPrice = agg.MaxPrice
		}
	}
	return maxPrice, nil
}

func (p *PostgresAdapter) GetLowestPrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	aggregates, err := p.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, fmt.Errorf("no price found for %s:%s", exchange, pair)
	}

	var minPrice float64
	for i, agg := range aggregates {
		if i == 0 || agg.MinPrice < minPrice {
			minPrice = agg.MinPrice
		}
	}
	return minPrice, nil
}

func (p *PostgresAdapter) GetAveragePrice(ctx context.Context, exchange, pair string, duration time.Duration) (float64, error) {
	aggregates, err := p.GetAggregates(ctx, exchange, pair, duration)
	if err != nil {
		return 0, err
	}
	if len(aggregates) == 0 {
		return 0, fmt.Errorf("no price found for %s:%s", exchange, pair)
	}

	var sum float64
	for _, agg := range aggregates {
		sum += agg.AveragePrice
	}
	return sum / float64(len(aggregates)), nil
}
