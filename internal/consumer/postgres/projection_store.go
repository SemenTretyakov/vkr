package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"event-delivery-lab/internal/event"
)

type ProjectionStore struct {
	db *pgxpool.Pool
}

func NewProjectionStore(db *pgxpool.Pool) *ProjectionStore {
	return &ProjectionStore{db: db}
}

func (s *ProjectionStore) InsertCreated(ctx context.Context, e event.Event) (bool, error) {
	const query = `
		INSERT INTO disposal_request_view
		    (request_id, event_id, version, product_id, warehouse_id, reason, occurred_at)
		VALUES ($1::text::uuid, $2::text::uuid, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING`
	tag, err := s.db.Exec(ctx, query,
		e.RequestID, e.EventID, e.Version, e.Payload.ProductID, e.Payload.WarehouseID, e.Payload.Reason, e.OccurredAt,
	)
	return tag.RowsAffected() == 1, err
}
