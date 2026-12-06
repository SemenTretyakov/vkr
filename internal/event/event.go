package event

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	Topic   = "disposal-requests"
	Created = "disposal_request.created"
)

var ErrInvalidPayload = errors.New("product_id, warehouse_id and reason are required")

type Payload struct {
	ProductID   int64  `json:"product_id"`
	WarehouseID int64  `json:"warehouse_id"`
	Reason      string `json:"reason"`
}

func (p Payload) Validate() error {
	if p.ProductID <= 0 || p.WarehouseID <= 0 || strings.TrimSpace(p.Reason) == "" {
		return ErrInvalidPayload
	}
	return nil
}

type Event struct {
	EventID       string    `json:"event_id"`
	Type          string    `json:"event_type"`
	SchemaVersion int       `json:"schema_version"`
	RequestID     string    `json:"request_id"`
	Version       int       `json:"version"`
	OccurredAt    time.Time `json:"occurred_at"`
	Payload       Payload   `json:"payload"`
}

func (e Event) ValidateCreated() error {
	if e.Type != Created || e.SchemaVersion != 1 || e.Version != 1 {
		return fmt.Errorf("unsupported event type or version")
	}
	if e.EventID == "" || e.RequestID == "" || e.OccurredAt.IsZero() {
		return fmt.Errorf("event_id, request_id and occurred_at are required")
	}
	return e.Payload.Validate()
}
