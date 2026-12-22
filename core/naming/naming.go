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

// DefaultMaxWatches bounds active cached Watch subscriptions per Selector.
const DefaultMaxWatches = 10_000

type selectorWatch struct {
	target   string
	ch       <-chan Event
	cancel   context.CancelFunc
	snap     atomic.Pointer[[]Endpoint]
	closed   atomic.Bool
	lastUsed atomic.Int64 // UnixNano monotonic ordering via selector seq counter
	drainMu  sync.Mutex
}

func (w *selectorWatch) drain() ([]Endpoint, bool) {
	if w.closed.Load() {
		return nil, false
	}
	// Fast path: return immutable snapshot without taking any lock if no event is buffered.
	select {
	default:
		if len(w.ch) == 0 {
			if ptr := w.snap.Load(); ptr != nil {
				return *ptr, true
			}
			return nil, true
		}
	}
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	if w.closed.Load() {
		return nil, false
	}
	for {
		select {
		case ev, ok := <-w.ch:
			if !ok {
				w.closed.Store(true)
				w.cancel()
				return nil, false
			}
			cp := cloneEndpoints(ev.Endpoints)
			w.snap.Store(&cp)
		default:
			if ptr := w.snap.Load(); ptr != nil {
				return *ptr, true
			}
			return nil, true
		}
	}
}

type watchCall struct {
	done chan struct{}
	eps  []Endpoint
	err  error
}

// Selector orchestrates Registry -> Router(s) -> LoadBalancer for each Client attempt,
// maintaining a bounded lazy Watch-backed immutable endpoint snapshot cache per target
// (falling back to Registry.Resolve when Watch is unsupported or closed).
type Selector struct {
	Registry     Registry
	Routers      []Router
	LoadBalancer LoadBalancer
	// MaxWatches bounds active Watch subscriptions held by the Selector.
	// Zero uses DefaultMaxWatches; negative disables eviction.
	MaxWatches int

	mu       sync.Mutex
	closed   bool
	seq      atomic.Int64
	watches  map[string]*selectorWatch
	inflight map[string]*watchCall
}

func (s *Selector) maxWatches() int {
	if s.MaxWatches == 0 {
		return DefaultMaxWatches
	}
	return s.MaxWatches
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
	if len(s.Routers) > 0 {
		for _, r := range s.Routers {
			if r == nil {
				continue
			}
			endpoints, err = r.Route(ctx, meta, endpoints)
			if err != nil {
				return Endpoint{}, err
			}
		}
	}
	if len(endpoints) == 0 {
		return Endpoint{}, errors.Newf(errors.CodeUnavailable, "no available endpoints for target %q", target).
			WithRetryable(true).
			WithRemediation("Verify service registration, router tags, or health probes for the target service.")
	}
	if s.LoadBalancer == nil {
		return endpoints[0].Clone(), nil
	}
	picked, err := s.LoadBalancer.Pick(ctx, meta, endpoints)
	if err != nil {
		return Endpoint{}, err
	}
	return picked.Clone(), nil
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
		existing.lastUsed.Store(s.seq.Add(1))
		if eps, ok := existing.drain(); ok {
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

	// Singleflight cold-start watch initialization per target.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return s.Registry.Resolve(ctx, target)
	}
	if existing = s.watches[target]; existing != nil {
		existing.lastUsed.Store(s.seq.Add(1))
		s.mu.Unlock()
		if eps, ok := existing.drain(); ok {
			return eps, nil
		}
		s.mu.Lock()
		if s.watches != nil && s.watches[target] == existing {
			delete(s.watches, target)
		}
	}
	if call, ok := s.inflight[target]; ok {
		s.mu.Unlock()
		if ctx != nil {
			select {
			case <-call.done:
				return call.eps, call.err
			case <-ctx.Done():
				return nil, errors.From(ctx.Err())
			}
		}
		<-call.done
		return call.eps, call.err
	}
	if s.inflight == nil {
		s.inflight = make(map[string]*watchCall)
	}
	call := &watchCall{done: make(chan struct{})}
	s.inflight[target] = call
	s.mu.Unlock()

	eps, err := s.startWatch(ctx, target)
	call.eps = eps
	call.err = err
	s.mu.Lock()
	delete(s.inflight, target)
	s.mu.Unlock()
	close(call.done)
	return eps, err
}

func (s *Selector) startWatch(ctx context.Context, target string) ([]Endpoint, error) {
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
		// Drain any event queued on ch while Resolve was in flight so an older
		// buffered initial snapshot cannot regress seed backward on the next read.
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					cancel()
					return seed, nil
				}
				seed = cloneEndpoints(ev.Endpoints)
			default:
				goto afterResolveDrain
			}
		}
	}
afterResolveDrain:
	// Never retain long-lived watches for empty/non-existent targets.
	if len(seed) == 0 {
		cancel()
		return seed, nil
	}

	w := &selectorWatch{
		target: target,
		ch:     ch,
		cancel: cancel,
	}
	w.snap.Store(&seed)
	w.lastUsed.Store(s.seq.Add(1))

	var evicted []*selectorWatch
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		return seed, nil
	}
	if s.watches == nil {
		s.watches = make(map[string]*selectorWatch)
	}
	if winner, exists := s.watches[target]; exists {
		winner.lastUsed.Store(s.seq.Add(1))
		s.mu.Unlock()
		cancel()
		if eps, ok := winner.drain(); ok {
			return eps, nil
		}
		return seed, nil
	}
	if limit := s.maxWatches(); limit > 0 {
		for len(s.watches) >= limit {
			var oldestKey string
			var oldestSeq int64
			first := true
			for k, cand := range s.watches {
				lu := cand.lastUsed.Load()
				if first || lu < oldestSeq {
					first = false
					oldestKey = k
					oldestSeq = lu
				}
			}
			if first {
				break
			}
			evicted = append(evicted, s.watches[oldestKey])
			delete(s.watches, oldestKey)
		}
	}
	s.watches[target] = w
	s.mu.Unlock()

	for _, ev := range evicted {
		ev.closed.Store(true)
		ev.cancel()
	}

	return seed, nil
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
		w.closed.Store(true)
		w.cancel()
	}
	return nil
}
