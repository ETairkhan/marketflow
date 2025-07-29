package exchange

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"marketflow/internal/domain"
	"net"
	"time"
)

type LiveExchange struct {
	name   string
	host   string
	port   int
	logger *slog.Logger
}

func NewLiveExchange(name, host string, port int, logger *slog.Logger) *LiveExchange {
	return &LiveExchange{
		name:   name,
		host:   host,
		port:   port,
		logger: logger,
	}
}

type tempPriceUpdate struct {
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"`
}

func (e *LiveExchange) FetchPrices(ctx context.Context, priceChan chan<- domain.PriceUpdate) {
	for {
		select {
		case <-ctx.Done():
			e.logger.Info("Stopping live exchange fetcher", "exchange", e.name)
			return
		default:
			conn, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", e.host, e.port), 5*time.Second)
			if err != nil {
				e.logger.Error("Failed to connect to exchange", "exchange", e.name, "error", err)
				time.Sleep(5 * time.Second)
				continue
			}
			defer conn.Close()

			scanner := bufio.NewScanner(conn)
			for scanner.Scan() {
				select {
				case <-ctx.Done():
					e.logger.Info("Stopping live exchange connection", "exchange", e.name)
					return
				default:
					line := scanner.Bytes()
					e.logger.Debug("Received raw data", "exchange", e.name, "data", string(line))

					var tempUpdate tempPriceUpdate
					if err := json.Unmarshal(line, &tempUpdate); err != nil {
						e.logger.Error("Failed to parse JSON price update", "error", err, "data", string(line))
						continue
					}

					if tempUpdate.Symbol == "" || tempUpdate.Price < 0 || tempUpdate.Timestamp == 0 {
						e.logger.Warn("Invalid price update received", "exchange", e.name, "data", string(line))
						continue
					}

					timestamp := time.UnixMilli(tempUpdate.Timestamp)
					update := domain.PriceUpdate{
						Exchange:  e.name,
						Pair:      tempUpdate.Symbol,
						Price:     tempUpdate.Price,
						Timestamp: timestamp,
					}

					priceChan <- update
					e.logger.Debug("Sent price update", "exchange", e.name, "pair", update.Pair, "price", update.Price, "timestamp", update.Timestamp)
				}
			}
			if err := scanner.Err(); err != nil {
				e.logger.Error("Error reading from connection", "exchange", e.name, "error", err)
			}
		}
	}
}
