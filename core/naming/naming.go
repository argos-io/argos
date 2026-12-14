// Package naming defines endpoint discovery, routing, load balancing, and
// selector abstractions for Client per-attempt endpoint resolution.
package naming

import (
	"context"
	"maps"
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

// Selector orchestrates Registry -> Router(s) -> LoadBalancer for each Client attempt.
type Selector struct {
	Registry     Registry
	Routers      []Router
	LoadBalancer LoadBalancer
}

// Select resolves, filters, and picks a target Endpoint.
func (s *Selector) Select(ctx context.Context, target string, meta message.Metadata) (Endpoint, error) {
	if s == nil || s.Registry == nil {
		return Endpoint{Address: target}, nil
	}
	endpoints, err := s.Registry.Resolve(ctx, target)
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

// Report feeds per-attempt latency and outcome back to the LoadBalancer.
func (s *Selector) Report(fb Feedback) {
	if s != nil && s.LoadBalancer != nil {
		s.LoadBalancer.Report(fb)
	}
}
