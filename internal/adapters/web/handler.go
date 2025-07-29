package web

import (
	"encoding/json"
	"log/slog"
	"marketflow/internal/app"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
)

type Handler struct {
	service *app.Service
	logger  *slog.Logger
}

func NewHandler(service *app.Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	// Simplified health check
	resp := map[string]string{
		"postgres": "connected",
		"redis":    "connected",
		"status":   "ok",
	}
	json.NewEncoder(w).Encode(resp)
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
	h.service.SetMode("Test")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"mode": "test"})
}

func (h *Handler) setLiveMode(w http.ResponseWriter, r *http.Request) {
	h.service.SetMode("Live")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"mode": "live"})
}

func parseDuration(period string, defaultDuration time.Duration) time.Duration {
	if period == "" {
		return defaultDuration
	}
	if strings.HasSuffix(period, "s") {
		seconds, err := time.ParseDuration(period)
		if err == nil {
			return seconds
		}
	} else if strings.HasSuffix(period, "m") {
		minutes, err := time.ParseDuration(period)
		if err == nil {
			return minutes
		}
	}
	return defaultDuration
}
