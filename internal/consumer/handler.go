// Package consumer applies disposal events to the local read model.
package consumer

import (
	"context"
	"fmt"
	"log/slog"

	"event-delivery-lab/internal/event"
)

type projectionStore interface {
	InsertCreated(ctx context.Context, e event.Event) (applied bool, err error)
}

type Handler struct {
	projections projectionStore
}

func NewHandler(projections projectionStore) *Handler {
	return &Handler{projections: projections}
}

func (h *Handler) Handle(ctx context.Context, e event.Event) error {
	if err := e.ValidateCreated(); err != nil {
		return fmt.Errorf("validate created event: %w", err)
	}
	applied, err := h.projections.InsertCreated(ctx, e)
	if err != nil {
		return fmt.Errorf("apply event %s: %w", e.EventID, err)
	}
	slog.Info("event processed", "event_id", e.EventID, "request_id", e.RequestID, "applied", applied)
	return nil
}
