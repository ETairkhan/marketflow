package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"marketflow/internal/adapters/cache"
	"marketflow/internal/adapters/exchange"
	"marketflow/internal/adapters/storage"
	"marketflow/internal/adapters/web"
	"marketflow/internal/app"
	"marketflow/internal/domain"
	"marketflow/internal/processor"
	"os"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Port      int                     `yaml:"port"`
	Redis     domain.RedisConfig      `yaml:"redis"`
	Postgres  domain.PostgresConfig   `yaml:"postgres"`
	Exchanges []domain.ExchangeConfig `yaml:"exchanges"`
	Mode      string                  `yaml:"mode"`
}

func main() {
	port := flag.Int("port", 8080, "Port number")
	help := flag.Bool("help", false, "Show usage information")
	flag.Parse()

	if *help {
		fmt.Println("Usage:")
		fmt.Println("  marketflow [--port <N>]")
		fmt.Println("  marketflow --help")
		fmt.Println("\nOptions:")
		fmt.Println("  --port N     Port number")
		os.Exit(0)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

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
	config.Port = *port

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
	for _, ec := range config.Exchanges {
		var ex domain.Exchange
		if config.Mode == "Test" {
			ex = exchange.NewTestExchange(ec.Name, ec.Host, ec.Port, logger)
		} else {
			ex = exchange.NewLiveExchange(ec.Name, ec.Host, ec.Port, logger)
		}
		exchangeAdapters = append(exchangeAdapters, ex)
	}

	dataProcessor := processor.NewProcessor(exchangeAdapters, cacheAdapter, storageAdapter, logger)
	go dataProcessor.Start(ctx)

	service := app.NewService(cacheAdapter, storageAdapter, logger)
	handler := web.NewHandler(service, logger)
	server := web.NewServer(config.Port, handler, logger)

	if err := server.Start(); err != nil {
		logger.Error("Server failed", "error", err)
		os.Exit(1)
	}
}
