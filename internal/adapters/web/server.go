package web

import (
	"context"
	"fmt"
	"github.com/go-chi/chi/v5"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type Server struct {
	port   int
	router *chi.Mux // Changed to chi.Mux to match chi router
	logger *slog.Logger
}

func NewServer(port int, handler *Handler, logger *slog.Logger) *Server {
	r := chi.NewRouter()
	r.Get("/health", handler.health)
	r.Get("/prices/latest/{symbol}", handler.getLatestPrice)
	r.Get("/prices/latest/{exchange}/{symbol}", handler.getLatestPrice)
	r.Get("/prices/highest/{symbol}", handler.getHighestPrice)
	r.Get("/prices/highest/{exchange}/{symbol}", handler.getHighestPrice)
	r.Get("/prices/lowest/{symbol}", handler.getLowestPrice)
	r.Get("/prices/lowest/{exchange}/{symbol}", handler.getLowestPrice)
	r.Get("/prices/average/{symbol}", handler.getAveragePrice)
	r.Get("/prices/average/{exchange}/{symbol}", handler.getAveragePrice)
	r.Post("/mode/test", handler.setTestMode)
	r.Post("/mode/live", handler.setLiveMode)
	return &Server{port: port, router: r, logger: logger}
}

func (s *Server) Start() error {
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", s.port),
		Handler: s.router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("Server failed to start", "error", err)
			os.Exit(1)
		}
	}()

	s.logger.Info("Server started", "port", s.port)
	s.gracefulShutdown(srv)
	return nil
}

func (s *Server) gracefulShutdown(srv *http.Server) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	s.logger.Info("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		s.logger.Error("Server shutdown error", "error", err)
		os.Exit(1)
	}
	s.logger.Info("Server stopped")
}
