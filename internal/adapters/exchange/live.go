package exchange

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"time"

	"marketflow/internal/domain"
)

type LiveExchange struct {
	name   string
	host   string
	port   int
	logger *slog.Logger
}

func NewLiveExchange(name, host string, port int, logger *slog.Logger) *LiveExchange {
	return &LiveExchange{name: name, host: host, port: port, logger: logger}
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

			reader := bufio.NewReader(conn)
			for {
				select {
				case <-ctx.Done():
					conn.Close()
					return
				default:
					line, err := reader.ReadString('\n')
					if err != nil {
						e.logger.Error("Failed to read from exchange", "exchange", e.name, "error", err)
						conn.Close()
						time.Sleep(5 * time.Second)
						break
					}

					var update domain.PriceUpdate
					if err := json.Unmarshal([]byte(line), &update); err != nil {
						e.logger.Error("Failed to parse price update", "exchange", e.name, "error", err)
						continue
					}
					update.Exchange = e.name
					update.Timestamp = time.Now()
					priceChan <- update
				}
			}
		}
	}
}