package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"

	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/exchange"
	"marketflow/internal/adapters/storage"
	"marketflow/internal/adapters/web"
	"marketflow/internal/app"
	"marketflow/internal/domain"
	"marketflow/internal/processor"
)

type Config struct {
	Port      int                     `yaml:"port"`
	Mode      string                  `yaml:"mode"`
	Postgres  domain.PostgresConfig   `yaml:"postgres"`
	Redis     domain.RedisConfig      `yaml:"redis"`
	Exchanges []domain.ExchangeConfig `yaml:"exchanges"`
}

func main() {
	var port int
	var help bool
	flag.IntVar(&port, "port", 8080, "Port number")
	flag.BoolVar(&help, "help", false, "Display usage information")
	flag.Parse()

	if help {
		fmt.Println("Usage:")
		fmt.Println("  marketflow [--port <N>]")
		fmt.Println("  marketflow --help")
		fmt.Println("\nOptions:")
		fmt.Println("  --port N     Port number")
		os.Exit(0)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	configFile, err := os.ReadFile("config/config.yaml")
	if err != nil {
		logger.Error("Failed to read config file", "error", err)
		os.Exit(1)
	}

	var config Config
	if err := yaml.Unmarshal(configFile, &config); err != nil {
		logger.Error("Failed to parse config file", "error", err)
		os.Exit(1)
	}
	config.Port = port

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	redisClient := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", config.Redis.Host, config.Redis.Port),
		Password: config.Redis.Password,
		DB:       config.Redis.Database,
	})
	if _, err := redisClient.Ping(ctx).Result(); err != nil {
		logger.Error("Failed to connect to Redis", "error", err)
		os.Exit(1)
	}
	cacheAdapter := cache.NewRedisAdapter(redisClient, logger)

	db, err := storage.NewPostgresDB(ctx, config.Postgres)
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	storageAdapter := storage.NewPostgresAdapter(db, logger)

	var exchangeAdapters []domain.Exchange
	if config.Mode == "test" {
		for _, ec := range config.Exchanges {
			exchangeAdapters = append(exchangeAdapters, exchange.NewTestExchange(ec.Name, ec.Host, ec.Port, logger))
		}
	} else {
		for _, ec := range config.Exchanges {
			exchangeAdapters = append(exchangeAdapters, exchange.NewLiveExchange(ec.Name, ec.Host, ec.Port, logger))
		}
	}

	dataProcessor := processor.NewProcessor(exchangeAdapters, cacheAdapter, storageAdapter, logger)
	go dataProcessor.Start(ctx)

	service := app.NewService(cacheAdapter, storageAdapter, logger)
	handler := web.NewHandler(service, logger)

	server := web.NewServer(config.Port, handler, logger)
	go func() {
		if err := server.Start(); err != nil {
			logger.Error("Server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("Shutting down...")
	cancel()
	if err := server.Shutdown(ctx); err != nil {
		logger.Error("Server shutdown failed", "error", err)
	}
	if err := db.Close(); err != nil {
		logger.Error("Database close failed", "error", err)
	}
	if err := redisClient.Close(); err != nil {
		logger.Error("Redis close failed", "error", err)
	}
	logger.Info("Shutdown complete")
}
