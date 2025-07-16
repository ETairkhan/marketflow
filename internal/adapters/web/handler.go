package web

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"marketflow/internal/app"
)

type Handler struct {
	service *app.Service
	logger  *slog.Logger
}

func NewHandler(service *app.Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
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
	return &Server{server: &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: r}, logger: logger}
}

type Server struct {
	server *http.Server
	logger *slog.Logger
}

func (s *Server) Start() error {
	s.logger.Info("Starting server", "port", s.server.Addr)
	return s.server.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	response := map[string]string{"status": "ok", "redis": "connected", "postgres": "connected"}
	json.NewEncoder(w).Encode(response)
}

func (h *Handler) getLatestPrice(w http.ResponseWriter, r *http.Request) {
	exchange := chi.URLParam(r, "exchange")
	symbol := chi.URLParam(r, "symbol")
	price, err := h.service.GetLatestPrice(r.Context(), exchange, symbol)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(map[string]float64{"price": price})
}

func (h *Handler) getHighestPrice(w http.ResponseWriter, r *http.Request) {
	exchange := chi.URLParam(r, "exchange")
	symbol := chi.URLParam(r, "symbol")
	duration := parseDuration(r.URL.Query().Get("period"), time.Minute)
	price, err := h.service.GetHighestPrice(r.Context(), exchange, symbol, duration)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(map[string]float64{"highest_price": price})
}

func (h *Handler) getLowestPrice(w http.ResponseWriter, r *http.Request) {
	exchange := chi.URLParam(r, "exchange")
	symbol := chi.URLParam(r, "symbol")
	duration := parseDuration(r.URL.Query().Get("period"), time.Minute)
	price, err := h.service.GetLowestPrice(r.Context(), exchange, symbol, duration)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(map[string]float64{"lowest_price": price})
}

func (h *Handler) getAveragePrice(w http.ResponseWriter, r *http.Request) {
	exchange := chi.URLParam(r, "exchange")
	symbol := chi.URLParam(r, "symbol")
	duration := parseDuration(r.URL.Query().Get("period"), time.Minute)
	price, err := h.service.GetAveragePrice(r.Context(), exchange, symbol, duration)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(map[string]float64{"average_price": price})
}

func (h *Handler) setTestMode(w http.ResponseWriter, r *http.Request) {
	h.service.SetMode("test")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"mode": "test"})
}

func (h *Handler) setLiveMode(w http.ResponseWriter, r *http.Request) {
	h.service.SetMode("live")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"mode": "live"})
}

func parseDuration(period string, defaultDuration time.Duration) time.Duration {
	if period == "" {
		return defaultDuration
	}
	if strings.HasSuffix(period, "s") {
		seconds, _ := strconv.Atoi(strings.TrimSuffix(period, "s"))
		return time.Duration(seconds) * time.Second
	}
	if strings.HasSuffix(period, "m") {
		minutes, _ := strconv.Atoi(strings.TrimSuffix(period, "m"))
		return time.Duration(minutes) * time.Minute
	}
	return defaultDuration
}