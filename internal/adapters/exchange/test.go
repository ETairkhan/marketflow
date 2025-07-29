package exchange

import (
	"context"
	"fmt"
	"log/slog"
	"marketflow/internal/domain"
	"math/rand"
	"net"
	"time"
)

type TestExchange struct {
	name   string
	host   string
	port   int
	logger *slog.Logger
}

func NewTestExchange(name, host string, port int, logger *slog.Logger) *TestExchange {
	return &TestExchange{
		name:   name,
		host:   host,
		port:   port,
		logger: logger,
	}
}

func (e *TestExchange) FetchPrices(ctx context.Context, priceChan chan<- domain.PriceUpdate) {
	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", e.host, e.port))
	if err != nil {
		e.logger.Error("Failed to start test exchange server", "exchange", e.name, "error", err)
		return
	}
	defer listener.Close()

	go func() {
		<-ctx.Done()
		listener.Close()
	}()

	pairs := []string{"BTCUSDT", "DOGEUSDT", "TONUSDT", "SOLUSDT", "ETHUSDT"}
	for {
		select {
		case <-ctx.Done():
			e.logger.Info("Stopping test exchange generator", "exchange", e.name)
			return
		default:
			conn, err := listener.Accept()
			if err != nil {
				e.logger.Error("Failed to accept connection", "exchange", e.name, "error", err)
				continue
			}
			go func(conn net.Conn) {
				defer conn.Close()
				for {
					select {
					case <-ctx.Done():
						return
					default:
						pair := pairs[rand.Intn(len(pairs))]
						price := 1000.0 + rand.Float64()*1000.0
						update := domain.PriceUpdate{
							Exchange:  e.name,
							Pair:      pair,
							Price:     price,
							Timestamp: time.Now(),
						}
						priceChan <- update
						time.Sleep(500 * time.Millisecond)
					}
				}
			}(conn)
		}
	}
}
