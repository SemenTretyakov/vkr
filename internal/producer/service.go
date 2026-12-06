// Package producer implements the business operation of creating a disposal request.
package producer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"event-delivery-lab/internal/event"
)

var ErrPublicationUnconfirmed = errors.New("publication unconfirmed")

type Request struct {
	ID        string
	EventID   string
	CreatedAt time.Time
}

type requestStore interface {
	Insert(ctx context.Context, payload event.Payload) (Request, error)
}

type eventPublisher interface {
	Publish(ctx context.Context, e event.Event) error
}

type Service struct {
	requests requestStore
	events   eventPublisher
}

func NewService(requests requestStore, events eventPublisher) *Service {
	return &Service{requests: requests, events: events}
}

// Create saves the request before publishing its event. When publication is
// unconfirmed, it returns the IDs of the already-saved request and event.
func (s *Service) Create(ctx context.Context, payload event.Payload) (event.Event, error) {
	payload.Reason = strings.TrimSpace(payload.Reason)
	if err := payload.Validate(); err != nil {
		return event.Event{}, err
	}

	request, err := s.requests.Insert(ctx, payload)
	if err != nil {
		return event.Event{}, fmt.Errorf("insert disposal request: %w", err)
	}

	e := event.Event{
		EventID:       request.EventID,
		Type:          event.Created,
		SchemaVersion: 1,
		RequestID:     request.ID,
		Version:       1,
		OccurredAt:    request.CreatedAt,
		Payload:       payload,
	}
	if err := s.events.Publish(ctx, e); err != nil {
		return e, fmt.Errorf("%w: %w", ErrPublicationUnconfirmed, err)
	}
	return e, nil
}
