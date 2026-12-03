package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	"github.com/sirupsen/logrus"
)

// orderEventTimeout bounds one state change triggered by a Kafka event. The
// handler signature has no context of its own, so this is where a stuck
// database call is cut off.
const orderEventTimeout = 15 * time.Second

// OrderEventConsumer turns payment and shipment events into order status
// changes. Kafka delivers at least once, therefore every handler must be
// idempotent: a redelivered event must not change the order twice or emit a
// duplicate outbox event.
type OrderEventConsumer struct {
	orders Order
	log    *logrus.Entry
}

func NewOrderEventConsumer(orders Order, log *logrus.Entry) *OrderEventConsumer {
	return &OrderEventConsumer{
		orders: orders,
		log:    log.WithField("consumer", "order-events"),
	}
}

// PaymentSuccessfulEventAttributes extracts the business ids from the event
// payload. It runs in the WithEventAttributes decorator, so the handler itself
// stays free of telemetry calls.
func PaymentSuccessfulEventAttributes(event messaging.Event) []messaging.Attribute {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		return nil
	}

	return []messaging.Attribute{
		{Key: "order.id", Value: payment.OrderID},
		{Key: "payment.id", Value: payment.ID},
		{Key: "payment.status", Value: payment.Status},
	}
}

// ShipmentUpdatedEventAttributes extracts the shipment/order ids from the
// shipment.updated payload.
func ShipmentUpdatedEventAttributes(event messaging.Event) []messaging.Attribute {
	var shipment events.ShipmentPayload
	if err := json.Unmarshal(event.Data, &shipment); err != nil {
		return nil
	}

	return []messaging.Attribute{
		{Key: "order.id", Value: shipment.OrderID},
		{Key: "shipment.id", Value: shipment.ID},
		{Key: "shipment.status", Value: shipment.Status},
	}
}

// HandlePaymentSuccessful moves the order to PAID.
func (c *OrderEventConsumer) HandlePaymentSuccessful(
	ctx context.Context,
	event messaging.Event,
) messaging.HandlerResult {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		c.log.WithError(err).Warn("invalid payment.successful payload")
		return messaging.HandlerResult{Err: fmt.Errorf("decode payment.successful payload: %w", err)}
	}

	ctx, cancel := context.WithTimeout(ctx, orderEventTimeout)
	defer cancel()

	if err := c.orders.MarkPaid(ctx, payment.OrderID, event.ID, event.Type); err != nil {
		retry, err := c.handleError(err, "payment.successful", payment.OrderID)
		return messaging.HandlerResult{Retry: retry, Err: err}
	}

	c.log.WithFields(logrus.Fields{
		"order_id":   payment.OrderID,
		"payment_id": payment.ID,
	}).Info("order marked as paid")

	return messaging.HandlerResult{
		Attributes: []messaging.Attribute{
			{Key: "order.status", Value: "PAID"},
		},
	}
}

// HandlePaymentFailed moves an unpaid order to PAYMENT_FAILED. A late failure
// for an already paid order is ignored by the domain transition.
func (c *OrderEventConsumer) HandlePaymentFailed(
	ctx context.Context,
	event messaging.Event,
) messaging.HandlerResult {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		c.log.WithError(err).Warn("invalid payment.failed payload")
		return messaging.HandlerResult{Err: fmt.Errorf("decode payment.failed payload: %w", err)}
	}

	ctx, cancel := context.WithTimeout(ctx, orderEventTimeout)
	defer cancel()

	if err := c.orders.MarkPaymentFailed(ctx, payment.OrderID, event.ID, event.Type); err != nil {
		retry, err := c.handleError(err, "payment.failed", payment.OrderID)
		return messaging.HandlerResult{Retry: retry, Err: err}
	}

	return messaging.HandlerResult{
		Attributes: []messaging.Attribute{{Key: "order.status", Value: "PAYMENT_FAILED"}},
	}
}

// HandlePaymentRefunded cancels the order after payment-service refunds it.
func (c *OrderEventConsumer) HandlePaymentRefunded(
	ctx context.Context,
	event messaging.Event,
) messaging.HandlerResult {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		c.log.WithError(err).Warn("invalid payment.refunded payload")
		return messaging.HandlerResult{Err: fmt.Errorf("decode payment.refunded payload: %w", err)}
	}

	ctx, cancel := context.WithTimeout(ctx, orderEventTimeout)
	defer cancel()

	if err := c.orders.MarkCancelled(ctx, payment.OrderID, event.ID, event.Type); err != nil {
		retry, err := c.handleError(err, "payment.refunded", payment.OrderID)
		return messaging.HandlerResult{Retry: retry, Err: err}
	}

	return messaging.HandlerResult{
		Attributes: []messaging.Attribute{{Key: "order.status", Value: "CANCELLED"}},
	}
}

// shipmentStatusDelivered is the status the shipment service puts into
// ShipmentPayload.Status once the parcel reached the customer.
const shipmentStatusDelivered = "DELIVERED"

// HandleShipmentDelivered moves the order to COMPLETED. It is registered for
// shipment.updated, which is also emitted when delivery starts, so anything
// that is not an actual delivery is acknowledged and ignored.
func (c *OrderEventConsumer) HandleShipmentDelivered(
	ctx context.Context,
	event messaging.Event,
) messaging.HandlerResult {
	var shipment events.ShipmentPayload
	if err := json.Unmarshal(event.Data, &shipment); err != nil {
		c.log.WithError(err).Warn("invalid shipment.updated payload")
		return messaging.HandlerResult{Err: fmt.Errorf("decode shipment.updated payload: %w", err)}
	}

	if shipment.Status != shipmentStatusDelivered {
		c.log.WithFields(logrus.Fields{
			"order_id":    shipment.OrderID,
			"shipment_id": shipment.ID,
			"status":      shipment.Status,
		}).Debug("shipment event is not a delivery; ignored")

		return messaging.HandlerResult{}
	}

	ctx, cancel := context.WithTimeout(ctx, orderEventTimeout)
	defer cancel()

	if err := c.orders.MarkCompleted(ctx, shipment.OrderID, event.ID, event.Type); err != nil {
		retry, err := c.handleError(err, "shipment.delivered", shipment.OrderID)
		return messaging.HandlerResult{Retry: retry, Err: err}
	}

	c.log.WithFields(logrus.Fields{
		"order_id":    shipment.OrderID,
		"shipment_id": shipment.ID,
	}).Info("order marked as completed")

	return messaging.HandlerResult{
		Attributes: []messaging.Attribute{
			{Key: "order.status", Value: "COMPLETED"},
		},
	}
}

// handleError decides whether Kafka should retry. Business rejections (unknown
// order, cancelled order, bad payload) can never succeed on a retry, so they
// are logged and acknowledged; everything else is retried and eventually lands
// in the DLQ.
func (c *OrderEventConsumer) handleError(err error, event string, orderID int64) (bool, error) {
	if errors.Is(err, ErrInvalidArgument) ||
		errors.Is(err, ErrOrderNotFound) ||
		errors.Is(err, ErrOrderCancelled) ||
		errors.Is(err, ErrInvalidTransition) {
		c.log.WithError(err).WithFields(logrus.Fields{
			"event":    event,
			"order_id": orderID,
		}).Warn("event cannot be applied to the order; acknowledged without retry")
		return false, err
	}

	c.log.WithError(err).WithFields(logrus.Fields{
		"event":    event,
		"order_id": orderID,
	}).Error("failed to apply order event; will retry")
	return true, err
}
