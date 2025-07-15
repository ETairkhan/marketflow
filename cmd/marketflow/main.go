package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"marketflow/config"
	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/postgres"
	"marketflow/internal/app/logger"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func main() {
	// CLI flags

	// Load config and init logger
	cfg := config.Load()
	logger.Init(cfg.AppEnv)

	// Connect to PostgreSQL
	db, err := postgres.NewPostgresDB(cfg)
	if err != nil {
		logger.Error("failed to connect to DB", "err", err)
		return
	}
	defer db.Close()
	logger.Info("connected to PostgreSQL", "host", cfg.DB.Host, "db", cfg.DB.Name)

	// Initialize Redis cache
	cache.InitRedis(cfg)
	defer cache.CloseRedis()

	// Create basic router
	router := http.NewServeMux()

	// Register routes
	router.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("DB connection error"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	router.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("MarketFlow API"))
	})

	router.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		conn, err := net.Dial("tcp", "exchange:40101")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer conn.Close()

		w.Header().Set("Content-Type", "application/json")
		io.Copy(w, conn)
	})

	// Channel for graceful shutdown
	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, syscall.SIGINT, syscall.SIGTERM)

	// WaitGroup to wait for background goroutines
	var wg sync.WaitGroup
	wg.Add(1)

	// Context for cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Replace the problematic connection code with proper error handling
	// conn, err := net.Dial("tcp", "exchange1:40101") // Use service name directly
	// if err != nil {
	// 	logger.Error("Failed to connect to exchange1", "error", err)
	// 	// Try fallback exchanges if needed
	// 	conn, err = net.Dial("tcp", "exchange2:40102")
	// 	if err != nil {
	// 		logger.Error("Failed to connect to exchange2", "error", err)
	// 		conn, err = net.Dial("tcp", "exchange3:40103")
	// 		if err != nil {
	// 			logger.Error("Failed to connect to all exchanges", "error", err)
	// 			return
	// 		}
	// 	}
	// }
	// defer conn.Close()

	// Add timeout for write/read operations
	// conn.SetDeadline(time.Now().Add(5 * time.Second))
	// _, err = conn.Write([]byte("TEST\n"))
	// if err != nil {
	// 	logger.Error("Failed to write to exchange", "error", err)
	// 	return
	// }

	// buf := make([]byte, 1024)
	// n, err := conn.Read(buf)
	// if err != nil {
	// 	logger.Error("Failed to read from exchange", "error", err)
	// 	return
	// }
	// logger.Info("Exchange response", "data", string(buf[:n]))

	port := flag.Int("port", 8080, "Port number")
	flag.Parse()

	// Start background worker for data fetching and saving
	// In main.go, modify the background worker:
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(10 * time.Second) // Increased interval to reduce load
		defer ticker.Stop()
	
		logger.Info("Background worker started")
		exchangeOrder := []string{"exchange1:40101", "exchange2:40102", "exchange3:40103"}
	
		for {
			select {
			case <-ticker.C:
				logger.Debug("Starting new data fetch cycle")
	
				// Process exchanges in strict sequence with delays
				for i, endpoint := range exchangeOrder {
					logger.Debug(fmt.Sprintf("Processing exchange %d/%d", i+1, len(exchangeOrder)), 
						"endpoint", endpoint)
	
					// Add delay between exchanges (except first)
					if i > 0 {
						time.Sleep(2 * time.Second) // Pause between exchanges
					}
	
					prices, err := cache.FetchDataFromEndpoint(endpoint)
					if err != nil {
						logger.Error("Exchange fetch failed",
							"exchange", endpoint,
							"error", err)
						continue // Move to next exchange
					}
	
					if len(prices) == 0 {
						logger.Warn("Received empty price set",
							"exchange", endpoint)
						continue
					}
	
					// Cache data
					if err := cache.CacheDataInRedis(prices); err != nil {
						logger.Error("Redis cache failed",
							"exchange", endpoint,
							"error", err)
						continue
					}
	
					// Save to database
					if err := postgres.SavePrices(db, prices); err != nil {
						logger.Error("Database save failed",
							"exchange", endpoint,
							"error", err)
						continue
					}
	
					logger.Info("Successfully processed exchange",
						"exchange", endpoint,
						"priceCount", len(prices))
				}
	
			case <-ctx.Done():
				logger.Info("Stopping background worker")
				return
			}
		}
	}()

	// Start server in a separate goroutine
	go func() {
		addr := fmt.Sprintf(":%d", *port)
		logger.Info("starting server", "address", addr)

		if err := http.ListenAndServe(addr, router); err != nil {
			logger.Error("server failed", "error", err)
			stopChan <- syscall.SIGTERM // Trigger shutdown
		}
	}()

	// Wait for shutdown signal
	<-stopChan
	logger.Info("Shutting down server...")

	// Cancel context and wait for background goroutines
	cancel()
	wg.Wait()

	logger.Info("Server stopped gracefully")
}
