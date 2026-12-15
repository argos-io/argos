// Package order defines the pure Order aggregate, domain events, repository port,
// and domain sentinel errors with ZERO framework, transport, or persistence dependencies.
package order

import (
	"context"
	"errors"
	"strings"
	"time"
)

var (
	ErrInvalidOrder         = errors.New("order item and customer_id are required")
	ErrOrderNotFound        = errors.New("order not found")
	ErrOrderAlreadyCanceled = errors.New("order is already canceled")
)

type Status string

const (
	StatusCreated  Status = "created"
	StatusCanceled Status = "canceled"
)

// Order is the aggregate root owning creation and cancellation invariants.
type Order struct {
	ID         string
	CustomerID string
	Item       string
	Status     Status
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// OrderCreatedEvent is emitted after a new Order aggregate is persisted.
type OrderCreatedEvent struct {
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Item       string    `json:"item"`
	OccurredAt time.Time `json:"occurred_at"`
}

// OrderCanceledEvent is emitted after an Order transitions to StatusCanceled.
type OrderCanceledEvent struct {
	OrderID    string    `json:"order_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

// NewOrder enforces creation invariants without touching transport/database concerns.
func NewOrder(id, customerID, item string, now time.Time) (*Order, OrderCreatedEvent, error) {
	if strings.TrimSpace(id) == "" || strings.TrimSpace(customerID) == "" || strings.TrimSpace(item) == "" {
		return nil, OrderCreatedEvent{}, ErrInvalidOrder
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	agg := &Order{
		ID:         id,
		CustomerID: customerID,
		Item:       item,
		Status:     StatusCreated,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	ev := OrderCreatedEvent{
		OrderID:    agg.ID,
		CustomerID: agg.CustomerID,
		Item:       agg.Item,
		OccurredAt: now,
	}
	return agg, ev, nil
}

// Cancel enforces idempotency/state transition rules inside the aggregate.
func (o *Order) Cancel(now time.Time) (OrderCanceledEvent, error) {
	if o == nil {
		return OrderCanceledEvent{}, ErrOrderNotFound
	}
	if o.Status == StatusCanceled {
		return OrderCanceledEvent{}, ErrOrderAlreadyCanceled
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	o.Status = StatusCanceled
	o.UpdatedAt = now
	return OrderCanceledEvent{
		OrderID:    o.ID,
		OccurredAt: now,
	}, nil
}

// Repository is the outbound persistence port owned by the Domain layer.
type Repository interface {
	Save(ctx context.Context, agg *Order) error
	FindByID(ctx context.Context, id string) (*Order, error)
}
