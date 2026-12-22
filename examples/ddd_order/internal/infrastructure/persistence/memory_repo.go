// Package persistence provides the infrastructure MemoryRepository adapter
// implementing the Order domain.Repository port.
package persistence

import (
	"context"
	"sync"

	domain "github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
)

type MemoryRepository struct {
	mu     sync.RWMutex
	orders map[string]*domain.Order
}

var _ domain.Repository = (*MemoryRepository)(nil)

func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{orders: make(map[string]*domain.Order)}
}

func cloneOrder(agg *domain.Order) *domain.Order {
	if agg == nil {
		return nil
	}
	return &domain.Order{
		ID:         agg.ID,
		CustomerID: agg.CustomerID,
		Item:       agg.Item,
		Status:     agg.Status,
		CreatedAt:  agg.CreatedAt,
		UpdatedAt:  agg.UpdatedAt,
	}
}

func (r *MemoryRepository) Save(_ context.Context, agg *domain.Order) error {
	if agg == nil || agg.ID == "" {
		return domain.ErrInvalidOrder
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.orders == nil {
		r.orders = make(map[string]*domain.Order)
	}
	if existing, ok := r.orders[agg.ID]; ok && existing.Status == domain.StatusCanceled {
		return domain.ErrOrderAlreadyCanceled
	}
	r.orders[agg.ID] = cloneOrder(agg)
	return nil
}

func (r *MemoryRepository) FindByID(_ context.Context, id string) (*domain.Order, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	agg, ok := r.orders[id]
	if !ok {
		return nil, domain.ErrOrderNotFound
	}
	return cloneOrder(agg), nil
}
