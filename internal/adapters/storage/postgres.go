package storage

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	_ "github.com/lib/pq"

	"marketflow/internal/domain"
)

type PostgresAdapter struct {
	db     *sql.DB
	logger *slog.Logger
}

func NewPostgresDB(ctx context.Context, config domain.PostgresConfig) (*sql.DB, error) {
	connStr := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		config.Host, config.Port, config.User, config.Password, config.Database)
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}
	_, err = db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS market_data (
			pair_name VARCHAR(20) NOT NULL,
			exchange VARCHAR(50) NOT NULL,
			timestamp TIMESTAMP NOT NULL,
			average_price FLOAT NOT NULL,
			min_price FLOAT NOT NULL,
			max_price FLOAT NOT NULL,
			PRIMARY KEY (pair_name, exchange, timestamp)
		)
	`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create table: %w", err)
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
		return fmt.Errorf("failed to save aggregate: %w", err)
	}
	return nil
}

func (p *PostgresAdapter) GetAggregates(ctx context.Context, exchange, pair string, duration time.Duration) ([]domain.Aggregate, error) {
	query := `
		SELECT pair_name, exchange, timestamp, average_price, min_price, max_price
		FROM market_data
		WHERE pair_name = $1 AND timestamp >= $2
	`
	args := []interface{}{pair, time.Now().Add(-duration)}
	if exchange != "" {
		query += " AND exchange = $3"
		args = append(args, exchange)
	}
	query += " ORDER BY timestamp DESC"

	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		p.logger.Error("Failed to query aggregates", "error", err, "exchange", exchange, "pair", pair)
		return nil, fmt.Errorf("failed to query aggregates: %w", err)
	}
	defer rows.Close()

	var aggregates []domain.Aggregate
	for rows.Next() {
		var agg domain.Aggregate
		if err := rows.Scan(&agg.Pair, &agg.Exchange, &agg.Timestamp, &agg.AveragePrice, &agg.MinPrice, &agg.MaxPrice); err != nil {
			p.logger.Error("Failed to scan aggregate", "error", err)
			return nil, fmt.Errorf("failed to scan aggregate: %w", err)
		}
		aggregates = append(aggregates, agg)
	}
	if err := rows.Err(); err != nil {
		p.logger.Error("Rows error", "error", err)
		return nil, fmt.Errorf("rows error: %w", err)
	}
	return aggregates, nil
}
