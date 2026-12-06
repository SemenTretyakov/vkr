package producer

import (
	"context"
	"errors"
	"testing"
	"time"

	"event-delivery-lab/internal/event"
)

type insertFunc func(context.Context, event.Payload) (Request, error)

func (f insertFunc) Insert(ctx context.Context, p event.Payload) (Request, error) {
	return f(ctx, p)
}

type publishFunc func(context.Context, event.Event) error

func (f publishFunc) Publish(ctx context.Context, e event.Event) error {
	return f(ctx, e)
}

func TestCreateDoesNotPublishAfterFailedInsert(t *testing.T) {
	dbErr := errors.New("database down")
	svc := NewService(
		insertFunc(func(context.Context, event.Payload) (Request, error) { return Request{}, dbErr }),
		publishFunc(func(context.Context, event.Event) error {
			t.Fatal("published despite failed insert")
			return nil
		}),
	)
	_, err := svc.Create(t.Context(), event.Payload{ProductID: 1, WarehouseID: 2, Reason: "damaged"})
	if !errors.Is(err, dbErr) {
		t.Fatalf("got %v, want database error", err)
	}
}

func TestCreateReturnsPersistedIDsWhenPublicationIsUnconfirmed(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	request := Request{ID: "request-1", EventID: "event-1", CreatedAt: time.Unix(1, 0).UTC()}
	var inserted bool
	svc := NewService(
		insertFunc(func(_ context.Context, p event.Payload) (Request, error) {
			inserted = true
			return request, nil
		}),
		publishFunc(func(_ context.Context, e event.Event) error {
			if !inserted {
				t.Fatal("published before saving the request")
			}
			if e.RequestID != request.ID || e.EventID != request.EventID || e.Type != event.Created || e.Version != 1 {
				t.Fatalf("unexpected event: %+v", e)
			}
			return brokerErr
		}),
	)
	got, err := svc.Create(t.Context(), event.Payload{ProductID: 1, WarehouseID: 2, Reason: "damaged"})
	if !errors.Is(err, ErrPublicationUnconfirmed) || !errors.Is(err, brokerErr) {
		t.Fatalf("got %v, want unconfirmed publication wrapping broker error", err)
	}
	if got.RequestID != request.ID || got.EventID != request.EventID {
		t.Fatalf("missing persisted identifiers: %+v", got)
	}
}
