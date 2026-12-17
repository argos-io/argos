// Package naming defines endpoint discovery, routing, load balancing, and
// selector abstractions for Client per-attempt endpoint resolution.
package naming

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

// Endpoint represents a single addressable backend target instance.
type Endpoint struct {
	ID       string
	Address  string
	Network  string
	Weight   int
	Metadata map[string]string
}

// Clone returns a copy of the Endpoint with cloned Metadata.
func (e Endpoint) Clone() Endpoint {
	cp := e
	if e.Metadata != nil {
		cp.Metadata = maps.Clone(e.Metadata)
	}
	return cp
}

func cloneEndpoints(eps []Endpoint) []Endpoint {
	if len(eps) == 0 {
		return nil
	}
	out := make([]Endpoint, len(eps))
	for i, ep := range eps {
		out[i] = ep.Clone()
	}
	return out
}

// Event delivers an updated snapshot of resolved Endpoints during Watch.
type Event struct {
	Endpoints []Endpoint
}

// Feedback reports the outcome and latency of a single attempt against an Endpoint.
type Feedback struct {
	Endpoint  Endpoint
	Latency   time.Duration
	Err       error
	Retryable bool
}

// Registry resolves logical service targets to concrete Endpoints.
type Registry interface {
	Resolve(ctx context.Context, target string) ([]Endpoint, error)
	Watch(ctx context.Context, target string) (<-chan Event, error)
}

// Router filters or prioritizes candidate Endpoints using request metadata (e.g. canary/zone).
type Router interface {
	Route(ctx context.Context, meta message.Metadata, endpoints []Endpoint) ([]Endpoint, error)
}

// LoadBalancer selects a single Endpoint from routed candidates and consumes attempt feedback.
type LoadBalancer interface {
	Pick(ctx context.Context, meta message.Metadata, endpoints []Endpoint) (Endpoint, error)
	Report(fb Feedback)
}

type selectorWatch struct {
	ch     <-chan Event
	cancel context.CancelFunc
	mu     sync.Mutex
	snap   []Endpoint
	closed bool
}

func (w *selectorWatch) latest() ([]Endpoint, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, false
	}
	for {
		select {
		case ev, ok := <-w.ch:
			if !ok {
				w.closed = true
				w.cancel()
				return nil, false
			}
			w.snap = cloneEndpoints(ev.Endpoints)
		default:
			return cloneEndpoints(w.snap), true
		}
	}
}

// Selector orchestrates Registry -> Router(s) -> LoadBalancer for each Client attempt,
// maintaining a lazy Watch-backed endpoint snapshot cache per target (falling back to
// Registry.Resolve when Watch is unsupported or closed).
type Selector struct {
	Registry     Registry
	Routers      []Router
	LoadBalancer LoadBalancer

	mu      sync.Mutex
	closed  bool
	watches map[string]*selectorWatch
}

// Select resolves (via Watch-backed snapshot cache or Resolve fallback), filters, and picks a target Endpoint.
func (s *Selector) Select(ctx context.Context, target string, meta message.Metadata) (Endpoint, error) {
	if s == nil || s.Registry == nil {
		return Endpoint{Address: target}, nil
	}
	endpoints, err := s.resolveEndpoints(ctx, target)
	if err != nil {
		return Endpoint{}, err
	}
	for _, r := range s.Routers {
		if r == nil {
			continue
		}
		endpoints, err = r.Route(ctx, meta, endpoints)
		if err != nil {
			return Endpoint{}, err
		}
	}
	if len(endpoints) == 0 {
		return Endpoint{}, errors.Newf(errors.CodeUnavailable, "no available endpoints for target %q", target).
			WithRetryable(true).
			WithRemediation("Verify service registration, router tags, or health probes for the target service.")
	}
	if s.LoadBalancer == nil {
		return endpoints[0], nil
	}
	return s.LoadBalancer.Pick(ctx, meta, endpoints)
}

func (s *Selector) resolveEndpoints(ctx context.Context, target string) ([]Endpoint, error) {
	s.mu.Lock()
	closed := s.closed
	var existing *selectorWatch
	if !closed && s.watches != nil {
		existing = s.watches[target]
	}
	s.mu.Unlock()

	if existing != nil {
		if eps, ok := existing.latest(); ok {
			return eps, nil
		}
		s.mu.Lock()
		if s.watches != nil && s.watches[target] == existing {
			delete(s.watches, target)
		}
		s.mu.Unlock()
	}

	if closed {
		return s.Registry.Resolve(ctx, target)
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	var started atomic.Bool
	var stopCancel func() bool
	if ctx != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			if !started.Load() {
				cancel()
			}
		})
	}
	ch, watchErr := s.Registry.Watch(watchCtx, target)
	started.Store(true)
	if stopCancel != nil && !stopCancel() && watchCtx.Err() != nil {
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, errors.From(err)
		}
	}
	if watchErr != nil || ch == nil {
		cancel()
		return s.Registry.Resolve(ctx, target)
	}

	var seed []Endpoint
	hasSeed := false
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				cancel()
				return s.Registry.Resolve(ctx, target)
			}
			seed = cloneEndpoints(ev.Endpoints)
			hasSeed = true
		default:
			goto seeded
		}
	}
seeded:
	if !hasSeed {
		resolved, err := s.Registry.Resolve(ctx, target)
		if err != nil {
			cancel()
			return nil, err
		}
		seed = cloneEndpoints(resolved)
	}

	w := &selectorWatch{
		ch:     ch,
		cancel: cancel,
		snap:   seed,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		return cloneEndpoints(seed), nil
	}
	if s.watches == nil {
		s.watches = make(map[string]*selectorWatch)
	}
	if winner, exists := s.watches[target]; exists {
		s.mu.Unlock()
		cancel()
		if eps, ok := winner.latest(); ok {
			return eps, nil
		}
		return cloneEndpoints(seed), nil
	}
	s.watches[target] = w
	s.mu.Unlock()

	return cloneEndpoints(seed), nil
}

// Report feeds per-attempt latency and outcome back to the LoadBalancer.
func (s *Selector) Report(fb Feedback) {
	if s != nil && s.LoadBalancer != nil {
		s.LoadBalancer.Report(fb)
	}
}

// Close cancels all active Watch subscriptions held by the Selector.
func (s *Selector) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	watches := s.watches
	s.watches = nil
	s.mu.Unlock()

	for _, w := range watches {
		w.mu.Lock()
		w.closed = true
		w.cancel()
		w.mu.Unlock()
	}
	return nil
}
