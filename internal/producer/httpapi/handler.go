package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"event-delivery-lab/internal/event"
	"event-delivery-lab/internal/producer"
)

type handler struct {
	service *producer.Service
	ping    func(context.Context) error
}

func NewHandler(service *producer.Service, ping func(context.Context) error) http.Handler {
	h := handler{service: service, ping: ping}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("POST /disposal-requests", h.create)
	return mux
}

func (h handler) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := h.ping(ctx); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h handler) create(w http.ResponseWriter, r *http.Request) {
	var payload event.Payload
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if err := d.Decode(&payload); err != nil || d.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	e, err := h.service.Create(ctx, payload)
	switch {
	case err == nil:
		slog.Info("event published", "request_id", e.RequestID, "event_id", e.EventID)
		writeJSON(w, http.StatusCreated, e)
	case errors.Is(err, event.ErrInvalidPayload):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, producer.ErrPublicationUnconfirmed):
		slog.Error("publication unconfirmed", "error", err, "request_id", e.RequestID, "event_id", e.EventID)
		writeJSON(w, http.StatusServiceUnavailable, struct {
			RequestID string `json:"request_id"`
			EventID   string `json:"event_id"`
			Status    string `json:"status"`
		}{RequestID: e.RequestID, EventID: e.EventID, Status: "publication_unconfirmed"})
	default:
		slog.Error("create request failed", "error", err)
		http.Error(w, "database write failed", http.StatusInternalServerError)
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("write HTTP response", "error", err)
	}
}
