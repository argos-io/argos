// Package subscriber implements the Driving Adapter handling inbound CloudEvents domain events.
package subscriber

import (
	"context"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	domain "github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
)

// RegisterOrderEventSubscriber subscribes to OneWay OrderCreated domain events with explicit Ack.
func RegisterOrderEventSubscriber(srv *server.Server, onCreated func(orderID string), onCanceled func(orderID string)) error {
	createdSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "ddd.order.v1.OrderEvents",
			Name:    "OrderCreated",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(domain.OrderCreatedEvent) },
	}
	if err := srv.RegisterUnary(createdSpec, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		ev := req.Body.(*domain.OrderCreatedEvent)
		if req.Delivery != nil {
			_ = req.Delivery.Ack(ctx)
		}
		if onCreated != nil {
			onCreated(ev.OrderID)
		}
		return nil, nil
	}); err != nil {
		return err
	}

	canceledSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "ddd.order.v1.OrderEvents",
			Name:    "OrderCanceled",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(domain.OrderCanceledEvent) },
	}
	return srv.RegisterUnary(canceledSpec, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		ev := req.Body.(*domain.OrderCanceledEvent)
		if req.Delivery != nil {
			_ = req.Delivery.Ack(ctx)
		}
		if onCanceled != nil {
			onCanceled(ev.OrderID)
		}
		return nil, nil
	})
}
