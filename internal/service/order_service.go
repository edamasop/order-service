package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	"github.com/edamasop/observability/tracing"
	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"

	"order-service/internal/model"
	"order-service/internal/repository"
	"order-service/internal/schema"
)

const inboxConsumer = "order-service"
const limit = 20

type OrderService struct {
	orderRepository  repository.Order
	outboxRepository repository.Outbox
	inboxRepository  repository.Inbox
	txManager        repository.TxManager
	log              *logrus.Entry
}

func NewOrderService(
	orderRepository repository.Order,
	outboxRepository repository.Outbox,
	inboxRepository repository.Inbox,
	txManager repository.TxManager,
	log *logrus.Entry,
) *OrderService {
	return &OrderService{
		orderRepository:  orderRepository,
		outboxRepository: outboxRepository,
		inboxRepository:  inboxRepository,
		txManager:        txManager,
		log:              log,
	}
}

func (s *OrderService) Create(ctx context.Context, dto *schema.OrderCreate) (*schema.OrderResponse, error) {
	var created *model.Order

	err := s.txManager.WithinTransaction(ctx, func(ctx context.Context) error {
		order := &model.Order{
			CustomerID:  dto.CustomerID,
			OrderNumber: dto.OrderNumber,
			Status:      model.OrderStatusCreated,
			TotalAmount: dto.TotalAmount,
			Currency:    dto.Currency,
		}

		if err := s.orderRepository.Create(ctx, order); err != nil {
			s.log.WithError(err).Error("failed to create order")
			return err
		}

		tracing.SetOrderID(ctx, order.ID)
		tracing.SetOrderStatus(ctx, string(order.Status))

		if err := s.createOutboxEvent(ctx, order, events.OrderCreated, ""); err != nil {
			s.log.WithError(err).Error("failed to create outbox event")
			return err
		}

		s.log.WithField("order_id", order.ID).Info("order created")
		created = order

		return nil
	})
	if err != nil {
		return nil, err
	}

	return &schema.OrderResponse{
		ID:          created.ID,
		CustomerID:  created.CustomerID,
		OrderNumber: created.OrderNumber,
		Status:      created.Status,
		Currency:    created.Currency,
		TotalAmount: created.TotalAmount,
	}, nil
}

func (s *OrderService) GetByID(ctx context.Context, id int64) (*schema.OrderResponse, error) {
	order, err := s.orderRepository.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrOrderNotFound
		}

		s.log.WithError(err).WithField("order_id", id).Error("failed to get order")
		return nil, err
	}

	return &schema.OrderResponse{
		ID:          order.ID,
		CustomerID:  order.CustomerID,
		OrderNumber: order.OrderNumber,
		Status:      order.Status,
		Currency:    order.Currency,
		TotalAmount: order.TotalAmount,
	}, nil
}

func (s *OrderService) Update(ctx context.Context, id int64, dto *schema.OrderUpdate) error {
	return s.txManager.WithinTransaction(ctx, func(ctx context.Context) error {
		order, err := s.orderRepository.GetByID(ctx, id)
		if err != nil {
			s.log.WithError(err).WithField("order_id", id).Error("failed to get order")
			return err
		}

		order.OrderNumber = dto.OrderNumber
		order.Status = dto.Status
		order.TotalAmount = dto.TotalAmount
		order.Currency = dto.Currency

		if err := s.orderRepository.Update(ctx, order); err != nil {
			s.log.WithError(err).Error("failed to update order")
			return err
		}

		if err := s.createOutboxEvent(ctx, order, events.OrderUpdated, ""); err != nil {
			s.log.WithError(err).Error("failed to create outbox event")
			return err
		}

		s.log.WithField("order_id", order.ID).Info("order updated")

		return nil
	})
}

func (s *OrderService) Delete(ctx context.Context, id int64) error {
	return s.txManager.WithinTransaction(ctx, func(ctx context.Context) error {
		order, err := s.orderRepository.GetByID(ctx, id)
		if err != nil {
			s.log.WithError(err).WithField("order_id", id).Error("failed to get order")
			return err
		}

		if err := s.orderRepository.Delete(ctx, id); err != nil {
			s.log.WithError(err).Error("failed to delete order")
			return err
		}

		if err := s.createOutboxEvent(ctx, order, events.OrderDeleted, ""); err != nil {
			s.log.WithError(err).Error("failed to create outbox event")
			return err
		}

		s.log.WithField("order_id", order.ID).Info("order deleted")

		return nil
	})
}

func (s *OrderService) GetAllOrders(ctx context.Context, page, size int) ([]schema.OrderResponse, error) {
	page = max(page, 0)
	size = min(max(0, size), limit)

	orders, err := s.orderRepository.GetAllOrdersByPage(ctx, page, size)
	if err != nil {
		s.log.WithError(err).Error("failed to get orders")
		return nil, err
	}

	resp := []schema.OrderResponse{}
	for _, order := range orders {
		resp = append(resp, schema.OrderResponse{
			ID:          order.ID,
			CustomerID:  order.CustomerID,
			OrderNumber: order.OrderNumber,
			Status:      order.Status,
			Currency:    order.Currency,
			TotalAmount: order.TotalAmount,
		})
	}

	return resp, nil
}

func (s *OrderService) GetUserOrders(ctx context.Context, userID, page, size int) ([]schema.OrderResponse, error) {
	page = max(page, 0)
	size = min(max(0, size), limit)

	orders, err := s.orderRepository.GetUserOrdersByPage(ctx, userID, page, size)
	if err != nil {
		s.log.WithError(err).Error("failed to get orders")
		return nil, err
	}

	resp := []schema.OrderResponse{}
	for _, order := range orders {
		resp = append(resp, schema.OrderResponse{
			ID:          order.ID,
			CustomerID:  order.CustomerID,
			OrderNumber: order.OrderNumber,
			Status:      order.Status,
			Currency:    order.Currency,
			TotalAmount: order.TotalAmount,
		})
	}

	return resp, nil
}

// MarkPaid applies the payment.successful event. It is idempotent: an order
// that is already paid or completed is left untouched, so a redelivered event
// neither changes the state nor emits a second outbox event.
func (s *OrderService) MarkPaid(ctx context.Context, orderID int64, causeEventID, causeEventType string) error {
	return s.applyStatusTransition(ctx, orderID, events.OrderPaid, causeEventID, causeEventType, func(order *model.Order) (bool, error) {
		switch order.Status {
		case model.OrderStatusPaid, model.OrderStatusCompleted:
			// Already applied, or already further along: never move backwards.
			return false, nil
		case model.OrderStatusCancelled:
			return false, fmt.Errorf("%w: order %d", ErrOrderCancelled, orderID)
		}

		order.Status = model.OrderStatusPaid
		return true, nil
	})
}

// MarkCompleted applies the shipment.delivered event.
//
// A payment and a shipment event travel through different topics, so their
// relative order is not guaranteed: delivery may be consumed before the
// payment event. A delivered order is therefore allowed to go straight to
// COMPLETED instead of being stuck waiting for the payment event.
func (s *OrderService) MarkCompleted(ctx context.Context, orderID int64, causeEventID, causeEventType string) error {
	return s.applyStatusTransition(ctx, orderID, events.OrderCompleted, causeEventID, causeEventType, func(order *model.Order) (bool, error) {
		switch order.Status {
		case model.OrderStatusCompleted:
			return false, nil
		case model.OrderStatusCancelled:
			return false, fmt.Errorf("%w: order %d", ErrOrderCancelled, orderID)
		}

		order.Status = model.OrderStatusCompleted
		return true, nil
	})
}

// Cancel cancels an unpaid order. A paid order must be refunded first, which
// emits payment.refunded and is applied by MarkCancelled.
func (s *OrderService) Cancel(ctx context.Context, orderID int64) error {
	if orderID <= 0 {
		return fmt.Errorf("%w: order id must be positive", ErrInvalidArgument)
	}

	return s.txManager.WithinTransaction(ctx, func(ctx context.Context) error {
		order, err := s.orderRepository.GetByIDForUpdate(ctx, orderID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrOrderNotFound
			}
			return err
		}

		switch order.Status {
		case model.OrderStatusCancelled:
			return nil
		case model.OrderStatusCreated, model.OrderStatusPaymentFailed, model.OrderStatusPending:
			order.Status = model.OrderStatusCancelled
		default:
			return fmt.Errorf("%w: %s order must be refunded first", ErrInvalidTransition, order.Status)
		}

		if err := s.orderRepository.Update(ctx, order); err != nil {
			return err
		}
		return s.createOutboxEvent(ctx, order, events.OrderCancelled, "")
	})
}

// MarkPaymentFailed records a failed payment attempt. A late failure never
// moves an already paid order backwards.
func (s *OrderService) MarkPaymentFailed(ctx context.Context, orderID int64, causeEventID, causeEventType string) error {
	return s.applyStatusTransition(ctx, orderID, events.OrderPaymentFailed, causeEventID, causeEventType, func(order *model.Order) (bool, error) {
		switch order.Status {
		case model.OrderStatusPaymentFailed, model.OrderStatusPaid, model.OrderStatusCompleted:
			return false, nil
		case model.OrderStatusCancelled:
			return false, fmt.Errorf("%w: order %d", ErrOrderCancelled, orderID)
		}

		order.Status = model.OrderStatusPaymentFailed
		return true, nil
	})
}

// MarkCancelled applies payment.refunded and cancels the order.
func (s *OrderService) MarkCancelled(ctx context.Context, orderID int64, causeEventID, causeEventType string) error {
	return s.applyStatusTransition(ctx, orderID, events.OrderCancelled, causeEventID, causeEventType, func(order *model.Order) (bool, error) {
		switch order.Status {
		case model.OrderStatusCancelled:
			return false, nil
		case model.OrderStatusCompleted:
			return false, fmt.Errorf("%w: completed order cannot be cancelled", ErrInvalidTransition)
		}

		order.Status = model.OrderStatusCancelled
		return true, nil
	})
}

// applyStatusTransition serializes concurrent updates of one order with
// SELECT ... FOR UPDATE, then persists the new state and its outbox event in
// the same transaction.
func (s *OrderService) applyStatusTransition(
	ctx context.Context,
	orderID int64,
	eventType events.EventType,
	causeEventID string,
	causeEventType string,
	apply func(order *model.Order) (changed bool, err error),
) error {
	if orderID <= 0 {
		return fmt.Errorf("%w: order id must be positive", ErrInvalidArgument)
	}

	return s.txManager.WithinTransaction(ctx, func(ctx context.Context) error {
		// Inbox check and the business change share one transaction: a
		// duplicate event is acknowledged without touching the order, and a
		// crash rolls back both the inbox row and the outbox event.
		if causeEventID != "" {
			fresh, err := s.inboxRepository.MarkProcessed(ctx, inboxConsumer, causeEventID, causeEventType)
			if err != nil {
				return fmt.Errorf("mark event %s processed: %w", causeEventID, err)
			}
			if !fresh {
				s.log.WithField("event_id", causeEventID).Debug("duplicate event ignored by inbox")
				return nil
			}
		}

		order, err := s.orderRepository.GetByIDForUpdate(ctx, orderID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrOrderNotFound
			}

			return fmt.Errorf("get order %d for update: %w", orderID, err)
		}

		changed, err := apply(order)
		if err != nil {
			return err
		}
		if !changed {
			s.log.WithField("order_id", orderID).Debug("order event already applied; nothing to do")
			return nil
		}

		if err := s.orderRepository.Update(ctx, order); err != nil {
			return fmt.Errorf("update order %d: %w", orderID, err)
		}

		if err := s.createOutboxEvent(ctx, order, eventType, causeEventID); err != nil {
			return err
		}

		s.log.WithFields(logrus.Fields{
			"order_id": orderID,
			"status":   order.Status,
		}).Info("order status changed")

		return nil
	})
}

func (s *OrderService) createOutboxEvent(
	ctx context.Context,
	order *model.Order,
	eventType events.EventType,
	causeEventID string,
) error {
	payload, err := json.Marshal(events.OrderPayload{
		ID:          order.ID,
		OrderNumber: order.OrderNumber,
		CustomerID:  order.CustomerID,
		Status:      string(order.Status),
		TotalAmount: order.TotalAmount,
		Currency:    order.Currency,
	})
	if err != nil {
		return err
	}

	event := &model.OutboxEvent{
		AggregateID:   order.ID,
		EventType:     string(eventType),
		Payload:       payload,
		TraceParent:   tracing.TraceParent(ctx),
		EventID:       messaging.NewEventID(),
		CorrelationID: "order-" + strconv.FormatInt(order.ID, 10),
		CausationID:   causeEventID,
		Published:     false,
	}

	return s.outboxRepository.Create(ctx, event)
}
