// Package order implements CQRS CommandService and QueryService orchestrating
// domain.Order aggregates and outbound domain.Repository / EventPublisher ports.
package order

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	domain "github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
)

// EventPublisher is the outbound port for publishing domain events asynchronously.
type EventPublisher interface {
	PublishOrderCreated(ctx context.Context, ev domain.OrderCreatedEvent) error
	PublishOrderCanceled(ctx context.Context, ev domain.OrderCanceledEvent) error
}

// CommandService handles state-mutating write use cases.
type CommandService struct {
	repo domain.Repository
	pub  EventPublisher
	seq  atomic.Uint64
}

func NewCommandService(repo domain.Repository, pub EventPublisher) *CommandService {
	return &CommandService{repo: repo, pub: pub}
}

func (s *CommandService) CreateOrder(ctx context.Context, customerID, item string) (*domain.Order, error) {
	id := fmt.Sprintf("ord-%d", s.seq.Add(1))
	agg, ev, err := domain.NewOrder(id, customerID, item, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	if err := s.repo.Save(ctx, agg); err != nil {
		return nil, err
	}
	if s.pub != nil {
		if err := s.pub.PublishOrderCreated(ctx, ev); err != nil {
			return nil, err
		}
	}
	return agg, nil
}

func (s *CommandService) CancelOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	agg, err := s.repo.FindByID(ctx, orderID)
	if err != nil {
		return nil, err
	}
	ev, err := agg.Cancel(time.Now().UTC())
	if err != nil {
		return nil, err
	}
	if err := s.repo.Save(ctx, agg); err != nil {
		return nil, err
	}
	if s.pub != nil {
		if err := s.pub.PublishOrderCanceled(ctx, ev); err != nil {
			return nil, err
		}
	}
	return agg, nil
}

// QueryService handles read-only CQRS queries.
type QueryService struct {
	repo domain.Repository
}

func NewQueryService(repo domain.Repository) *QueryService {
	return &QueryService{repo: repo}
}

func (q *QueryService) GetOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	return q.repo.FindByID(ctx, orderID)
}
