package repository

import (
	"context"
	"order-service/internal/model"
	"order-service/internal/repository/postgres"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Order interface {
	Create(ctx context.Context, order *model.Order) error
	GetByID(ctx context.Context, id int64) (*model.Order, error)
	// GetByIDForUpdate locks the row for the duration of the transaction so
	// concurrent status transitions of the same order are serialized.
	GetByIDForUpdate(ctx context.Context, id int64) (*model.Order, error)
	Update(ctx context.Context, order *model.Order) error
	Delete(ctx context.Context, id int64) error
	GetAllOrdersByPage(ctx context.Context, page int, size int) ([]model.Order, error)
	GetUserOrdersByPage(ctx context.Context, userID, page int, size int) ([]model.Order, error)
}

type Idempotency interface {
	Execute(ctx context.Context, ownerID int64, key, method, path, requestHash string, action func(context.Context) (int, []byte, error)) (status int, response []byte, replayed bool, err error)
}

type Inbox interface {
	// MarkProcessed inserts (consumer, eventID) into the inbox and reports
	// whether it was new. It must be called inside the business transaction.
	MarkProcessed(ctx context.Context, consumer, eventID, eventType string) (bool, error)
}

type Outbox interface {
	Create(ctx context.Context, event *model.OutboxEvent) error
	GetByID(ctx context.Context, id int64) (*model.OutboxEvent, error)
	Update(ctx context.Context, event *model.OutboxEvent) error
	Delete(ctx context.Context, id int64) error
	GetUnpublished(ctx context.Context, limit int) ([]*model.OutboxEvent, error)
	ClaimUnpublished(ctx context.Context, limit int, lease time.Duration) ([]*model.OutboxEvent, error)
	MarkPublished(ctx context.Context, id int64) error
	// Park stops claiming an event that exhausted its publish attempts.
	Park(ctx context.Context, id int64, reason string) error
	// DeletePublishedBefore removes published rows older than the cutoff.
	DeletePublishedBefore(ctx context.Context, before time.Time) (int64, error)
	// CountPending reports the outbox backlog for monitoring.
	CountPending(ctx context.Context) (pending int64, parked int64, err error)
}

type Repositories struct {
	TxManager   TxManager
	Order       Order
	Outbox      Outbox
	Inbox       Inbox
	Idempotency Idempotency
}

func NewRepositories(db *pgxpool.Pool) *Repositories {
	return &Repositories{
		TxManager:   postgres.NewTxManager(db),
		Order:       postgres.NewOrderRepository(db),
		Outbox:      postgres.NewOutboxRepository(db),
		Inbox:       postgres.NewInboxRepository(db),
		Idempotency: postgres.NewIdempotencyRepository(db),
	}
}
