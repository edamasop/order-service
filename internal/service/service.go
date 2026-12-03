package service

import (
	"context"
	"order-service/internal/repository"

	"order-service/internal/schema"

	"github.com/sirupsen/logrus"
)

type Order interface {
	Create(ctx context.Context, dto *schema.OrderCreate) (*schema.OrderResponse, error)
	GetByID(ctx context.Context, id int64) (*schema.OrderResponse, error)
	Update(ctx context.Context, id int64, dto *schema.OrderUpdate) error
	Delete(ctx context.Context, id int64) error
	GetAllOrders(ctx context.Context, page, size int) ([]schema.OrderResponse, error)
	GetUserOrders(ctx context.Context, userID, page, size int) ([]schema.OrderResponse, error)
	Cancel(ctx context.Context, orderID int64) error

	// MarkPaid and MarkCompleted are driven by Kafka events, not by HTTP.
	MarkPaid(ctx context.Context, orderID int64, causeEventID, causeEventType string) error
	MarkCompleted(ctx context.Context, orderID int64, causeEventID, causeEventType string) error
	MarkPaymentFailed(ctx context.Context, orderID int64, causeEventID, causeEventType string) error
	MarkCancelled(ctx context.Context, orderID int64, causeEventID, causeEventType string) error
}

type Services struct {
	Order Order
}

func NewServices(repos *repository.Repositories, entry *logrus.Entry) *Services {
	return &Services{
		Order: NewOrderService(repos.Order, repos.Outbox, repos.Inbox, repos.TxManager, entry),
	}
}
