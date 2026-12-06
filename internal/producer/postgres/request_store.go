package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"event-delivery-lab/internal/event"
	"event-delivery-lab/internal/producer"
)

type RequestStore struct {
	db *pgxpool.Pool
}

func NewRequestStore(db *pgxpool.Pool) *RequestStore {
	return &RequestStore{db: db}
}

func (s *RequestStore) Insert(ctx context.Context, payload event.Payload) (producer.Request, error) {
	const query = `
		INSERT INTO disposal_request (product_id, warehouse_id, reason)
		VALUES ($1, $2, $3)
		RETURNING id::text, event_id::text, created_at`

	var request producer.Request
	err := s.db.QueryRow(ctx, query, payload.ProductID, payload.WarehouseID, payload.Reason).
		Scan(&request.ID, &request.EventID, &request.CreatedAt)
	if err != nil {
		return producer.Request{}, err
	}

	return request, nil
}
