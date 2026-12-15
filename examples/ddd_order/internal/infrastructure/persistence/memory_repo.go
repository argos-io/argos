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

func (r *MemoryRepository) Save(_ context.Context, agg *domain.Order) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *agg
	r.orders[agg.ID] = &cp
	return nil
}

func (r *MemoryRepository) FindByID(_ context.Context, id string) (*domain.Order, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	agg, ok := r.orders[id]
	if !ok {
		return nil, domain.ErrOrderNotFound
	}
	cp := *agg
	return &cp, nil
}
