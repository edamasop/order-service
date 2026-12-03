package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	"github.com/sirupsen/logrus"

	"order-service/internal/schema"
)

type fakeOrderService struct {
	markPaidCalls      int
	markCompletedCalls int
	gotOrderID         int64
	gotEventID         string
	gotEventType       string
	markPaidErr        error
	markCompletedErr   error
}

func (f *fakeOrderService) Create(context.Context, *schema.OrderCreate) (*schema.OrderResponse, error) {
	return nil, nil
}
func (f *fakeOrderService) GetByID(context.Context, int64) (*schema.OrderResponse, error) {
	return nil, nil
}
func (f *fakeOrderService) Update(context.Context, int64, *schema.OrderUpdate) error { return nil }
func (f *fakeOrderService) Delete(context.Context, int64) error                      { return nil }
func (f *fakeOrderService) GetAllOrders(context.Context, int, int) ([]schema.OrderResponse, error) {
	return nil, nil
}
func (f *fakeOrderService) GetUserOrders(context.Context, int, int, int) ([]schema.OrderResponse, error) {
	return nil, nil
}
func (f *fakeOrderService) MarkPaid(_ context.Context, orderID int64, eventID, eventType string) error {
	f.markPaidCalls++
	f.gotOrderID = orderID
	f.gotEventID = eventID
	f.gotEventType = eventType
	return f.markPaidErr
}

func (f *fakeOrderService) MarkCompleted(_ context.Context, orderID int64, eventID, eventType string) error {
	f.markCompletedCalls++
	f.gotOrderID = orderID
	f.gotEventID = eventID
	f.gotEventType = eventType
	return f.markCompletedErr
}

func (f *fakeOrderService) MarkPaymentFailed(context.Context, int64, string, string) error {
	return nil
}
func (f *fakeOrderService) MarkCancelled(context.Context, int64, string, string) error { return nil }
func (f *fakeOrderService) Cancel(context.Context, int64) error                        { return nil }

func TestHandlePaymentSuccessful(t *testing.T) {
	transient := errors.New("database is down")

	tests := []struct {
		name          string
		payload       string
		err           error
		wantRetry     bool
		wantErr       bool
		wantStatus    string
		wantPaidCalls int
	}{
		{
			name:          "marks order paid",
			payload:       `{"id":7,"order_id":42,"customer_id":5,"status":"success","total_amount":"1500.00","currency":"KZT"}`,
			wantStatus:    "PAID",
			wantPaidCalls: 1,
		},
		{
			name:          "business rejection is not retried",
			payload:       `{"id":7,"order_id":42,"customer_id":5,"status":"success"}`,
			err:           ErrOrderNotFound,
			wantErr:       true,
			wantPaidCalls: 1,
		},
		{
			name:          "transient failure is retried",
			payload:       `{"id":7,"order_id":42,"customer_id":5,"status":"success"}`,
			err:           transient,
			wantRetry:     true,
			wantErr:       true,
			wantPaidCalls: 1,
		},
		{
			name:          "invalid payload is not retried",
			payload:       `{not-json`,
			wantErr:       true,
			wantPaidCalls: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeOrderService{markPaidErr: tt.err}
			consumer := NewOrderEventConsumer(fake, logrus.NewEntry(logrus.New()))

			result := consumer.HandlePaymentSuccessful(context.Background(), messaging.Event{
				ID:   "evt-payment-1",
				Type: string(events.PaymentStatusSuccessful),
				Data: json.RawMessage(tt.payload),
			})

			if result.Err != nil != tt.wantErr {
				t.Fatalf("error mismatch: %v", result.Err)
			}
			if result.Retry != tt.wantRetry {
				t.Fatalf("retry mismatch: got %v want %v", result.Retry, tt.wantRetry)
			}
			if fake.markPaidCalls != tt.wantPaidCalls {
				t.Fatalf("markPaid calls: got %d want %d", fake.markPaidCalls, tt.wantPaidCalls)
			}
			if tt.wantPaidCalls > 0 && (fake.gotEventID != "evt-payment-1" || fake.gotEventType != string(events.PaymentStatusSuccessful)) {
				t.Fatalf("event metadata not forwarded: id=%q type=%q", fake.gotEventID, fake.gotEventType)
			}
			if tt.wantStatus != "" {
				if len(result.Attributes) != 1 || result.Attributes[0].Key != "order.status" || result.Attributes[0].Value != tt.wantStatus {
					t.Fatalf("unexpected attributes: %#v", result.Attributes)
				}
			}
		})
	}
}

func TestHandleShipmentDelivered(t *testing.T) {
	tests := []struct {
		name               string
		payload            string
		wantCompletedCalls int
		wantStatus         string
		wantErr            bool
	}{
		{
			name:               "delivered completes the order",
			payload:            `{"id":9,"order_id":42,"customer_id":5,"status":"DELIVERED"}`,
			wantCompletedCalls: 1,
			wantStatus:         "COMPLETED",
		},
		{
			name:    "shipping update is ignored",
			payload: `{"id":9,"order_id":42,"customer_id":5,"status":"SHIPPING"}`,
		},
		{
			name:    "invalid payload",
			payload: `{not-json`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeOrderService{}
			consumer := NewOrderEventConsumer(fake, logrus.NewEntry(logrus.New()))

			result := consumer.HandleShipmentDelivered(context.Background(), messaging.Event{
				ID:   "evt-shipment-1",
				Type: string(events.ShipmentUpdated),
				Data: json.RawMessage(tt.payload),
			})

			if result.Err != nil != tt.wantErr {
				t.Fatalf("error mismatch: %v", result.Err)
			}
			if fake.markCompletedCalls != tt.wantCompletedCalls {
				t.Fatalf("markCompleted calls: got %d want %d", fake.markCompletedCalls, tt.wantCompletedCalls)
			}
			if tt.wantStatus != "" {
				if len(result.Attributes) != 1 || result.Attributes[0].Value != tt.wantStatus {
					t.Fatalf("unexpected attributes: %#v", result.Attributes)
				}
			}
		})
	}
}
