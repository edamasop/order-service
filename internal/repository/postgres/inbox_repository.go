package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// InboxRepository implements the consumer-side deduplication table. The insert
// participates in the same transaction as the business change, which is what
// turns at-least-once delivery into an exactly-once effect.
type InboxRepository struct {
	db *pgxpool.Pool
}

func NewInboxRepository(db *pgxpool.Pool) *InboxRepository {
	return &InboxRepository{db: db}
}

func (r *InboxRepository) querier(ctx context.Context) Querier {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx
	}

	return r.db
}

// MarkProcessed reports whether this (consumer, event) pair is new. A duplicate
// returns (false, nil); the caller must then acknowledge the Kafka message
// without applying the business change again.
func (r *InboxRepository) MarkProcessed(
	ctx context.Context,
	consumer string,
	eventID string,
	eventType string,
) (bool, error) {
	if eventID == "" {
		// Legacy event without an id: no safe deduplication key, let the
		// business guards decide.
		return true, nil
	}

	tag, err := r.querier(ctx).Exec(ctx, `
		INSERT INTO inbox_events (consumer, event_id, event_type)
		VALUES ($1, $2, $3)
		ON CONFLICT (consumer, event_id) DO NOTHING`,
		consumer, eventID, eventType,
	)
	if err != nil {
		return false, err
	}

	return tag.RowsAffected() == 1, nil
}
