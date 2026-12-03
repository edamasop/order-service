package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"order-service/internal/model"
)

type fakeTxManager struct{}

func (fakeTxManager) WithinTransaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type fakeInbox struct {
	fresh bool
	err   error
}

func (f *fakeInbox) MarkProcessed(context.Context, string, string, string) (bool, error) {
	return f.fresh, f.err
}

type fakeOrderRepository struct {
	order  *model.Order
	err    error
	update int
}

func (f *fakeOrderRepository) Create(context.Context, *model.Order) error { return nil }
func (f *fakeOrderRepository) GetByID(context.Context, int64) (*model.Order, error) {
	return f.order, f.err
}
func (f *fakeOrderRepository) GetByIDForUpdate(context.Context, int64) (*model.Order, error) {
	if f.err != nil {
		return nil, f.err
	}
	copy := *f.order
	return &copy, nil
}
func (f *fakeOrderRepository) Update(_ context.Context, order *model.Order) error {
	f.update++
	f.order.Status = order.Status
	return nil
}
func (f *fakeOrderRepository) Delete(context.Context, int64) error { return nil }
func (r *fakeOrderRepository) GetAllOrdersByPage(ctx context.Context, page int, size int) ([]model.Order, error) {
	return nil, nil
}
func (r *fakeOrderRepository) GetUserOrdersByPage(ctx context.Context, userID int, page int, size int) ([]model.Order, error) {
	return nil, nil
}

type fakeOutbox struct {
	events []*model.OutboxEvent
}

func (f *fakeOutbox) Create(_ context.Context, event *model.OutboxEvent) error {
	f.events = append(f.events, event)
	return nil
}
func (f *fakeOutbox) GetByID(context.Context, int64) (*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) Update(context.Context, *model.OutboxEvent) error { return nil }
func (f *fakeOutbox) Delete(context.Context, int64) error              { return nil }
func (f *fakeOutbox) GetUnpublished(context.Context, int) ([]*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) ClaimUnpublished(context.Context, int, time.Duration) ([]*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) MarkPublished(context.Context, int64) error { return nil }
func (f *fakeOutbox) Park(context.Context, int64, string) error  { return nil }
func (f *fakeOutbox) DeletePublishedBefore(context.Context, time.Time) (int64, error) {
	return 0, nil
}
func (f *fakeOutbox) CountPending(context.Context) (int64, int64, error) { return 0, 0, nil }

func TestMarkPaidInbox(t *testing.T) {
	inboxErr := errors.New("inbox unavailable")

	tests := []struct {
		name       string
		fresh      bool
		inboxErr   error
		wantErr    bool
		wantStatus model.OrderStatus
		wantEvents int
	}{
		{
			name:       "fresh event applies the transition",
			fresh:      true,
			wantStatus: model.OrderStatusPaid,
			wantEvents: 1,
		},
		{
			name:       "duplicate event is a no-op",
			fresh:      false,
			wantStatus: model.OrderStatusCreated,
			wantEvents: 0,
		},
		{
			name:       "inbox failure aborts the transaction",
			fresh:      true,
			inboxErr:   inboxErr,
			wantErr:    true,
			wantStatus: model.OrderStatusCreated,
			wantEvents: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orderRepo := &fakeOrderRepository{order: &model.Order{
				ID:     42,
				Status: model.OrderStatusCreated,
			}}
			outbox := &fakeOutbox{}
			service := NewOrderService(
				orderRepo,
				outbox,
				&fakeInbox{fresh: tt.fresh, err: tt.inboxErr},
				fakeTxManager{},
				logrus.NewEntry(logrus.New()),
			)

			err := service.MarkPaid(context.Background(), 42, "evt-1", "payment.successful")

			if (err != nil) != tt.wantErr {
				t.Fatalf("error mismatch: %v", err)
			}
			if orderRepo.order.Status != tt.wantStatus {
				t.Fatalf("status: got %s want %s", orderRepo.order.Status, tt.wantStatus)
			}
			if len(outbox.events) != tt.wantEvents {
				t.Fatalf("outbox events: got %d want %d", len(outbox.events), tt.wantEvents)
			}
			if len(outbox.events) == 1 {
				event := outbox.events[0]
				if event.EventID == "" || event.CorrelationID != "order-42" || event.CausationID != "evt-1" {
					t.Fatalf("event metadata missing: %#v", event)
				}
			}
		})
	}
}
