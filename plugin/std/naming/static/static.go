// Package static provides zero-dependency static Endpoint discovery,
// RoundRobin, and P2C-EWMA LoadBalancers.
package static

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
)

// Registry is an immutable/updatable in-process static endpoint registry.
type Registry struct {
	mu      sync.RWMutex
	targets map[string][]naming.Endpoint
}

// NewRegistry creates a static Registry keyed by target name.
// If target is omitted on lookups, falls back to direct Endpoint{Address: target}.
func NewRegistry(byTarget map[string][]naming.Endpoint) *Registry {
	cp := make(map[string][]naming.Endpoint, len(byTarget))
	for k, eps := range byTarget {
		list := make([]naming.Endpoint, len(eps))
		for i, ep := range eps {
			list[i] = ep.Clone()
		}
		cp[k] = list
	}
	return &Registry{targets: cp}
}

func (r *Registry) Resolve(_ context.Context, target string) ([]naming.Endpoint, error) {
	if r == nil {
		return []naming.Endpoint{{Address: target}}, nil
	}
	r.mu.RLock()
	eps, ok := r.targets[target]
	r.mu.RUnlock()
	if !ok {
		if target == "" {
			return nil, errors.New(errors.CodeNotFound, "empty target")
		}
		return []naming.Endpoint{{ID: target, Address: target}}, nil
	}
	out := make([]naming.Endpoint, len(eps))
	for i, ep := range eps {
		out[i] = ep.Clone()
	}
	return out, nil
}

func (r *Registry) Watch(ctx context.Context, target string) (<-chan naming.Event, error) {
	eps, err := r.Resolve(ctx, target)
	if err != nil {
		return nil, err
	}
	ch := make(chan naming.Event, 1)
	ch <- naming.Event{Endpoints: eps}
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

// RoundRobin selects candidate endpoints sequentially.
type RoundRobin struct {
	idx atomic.Uint64
}

func (rr *RoundRobin) Pick(_ context.Context, _ message.Metadata, endpoints []naming.Endpoint) (naming.Endpoint, error) {
	if len(endpoints) == 0 {
		return naming.Endpoint{}, errors.New(errors.CodeUnavailable, "no endpoints available").WithRetryable(true)
	}
	n := rr.idx.Add(1) - 1
	return endpoints[n%uint64(len(endpoints))], nil
}

func (rr *RoundRobin) Report(naming.Feedback) {}

// P2CEWMA implements Power-of-Two-Choices load balancing weighted by EWMA latency and error rate.
type P2CEWMA struct {
	mu    sync.Mutex
	stats map[string]*ewmaStat
}

type ewmaStat struct {
	ewmaNS    float64
	errorRate float64
}

func NewP2CEWMA() *P2CEWMA {
	return &P2CEWMA{
		stats: make(map[string]*ewmaStat),
	}
}

func (p *P2CEWMA) Pick(_ context.Context, _ message.Metadata, endpoints []naming.Endpoint) (naming.Endpoint, error) {
	if len(endpoints) == 0 {
		return naming.Endpoint{}, errors.New(errors.CodeUnavailable, "no endpoints available").WithRetryable(true)
	}
	if len(endpoints) == 1 {
		return endpoints[0], nil
	}
	i := rand.IntN(len(endpoints))
	j := rand.IntN(len(endpoints) - 1)
	if j >= i {
		j++
	}

	p.mu.Lock()
	ci := p.costLocked(endpoints[i])
	cj := p.costLocked(endpoints[j])
	p.mu.Unlock()

	if cj < ci {
		return endpoints[j], nil
	}
	return endpoints[i], nil
}

func (p *P2CEWMA) Report(fb naming.Feedback) {
	key := endpointKey(fb.Endpoint)
	if key == "" {
		return
	}
	const alpha = 0.25
	lat := math.Max(float64(fb.Latency.Nanoseconds()), 1)
	errSample := 0.0
	if fb.Err != nil {
		errSample = 1.0
	}

	p.mu.Lock()
	st, ok := p.stats[key]
	if !ok {
		st = &ewmaStat{ewmaNS: lat, errorRate: errSample}
		p.stats[key] = st
	} else {
		st.ewmaNS = alpha*lat + (1-alpha)*st.ewmaNS
		st.errorRate = alpha*errSample + (1-alpha)*st.errorRate
	}
	p.mu.Unlock()
}

func (p *P2CEWMA) costLocked(ep naming.Endpoint) float64 {
	st, ok := p.stats[endpointKey(ep)]
	if !ok {
		return 1e6 // 1ms neutral baseline for unseen endpoints
	}
	weight := float64(ep.Weight)
	if weight <= 0 {
		weight = 1
	}
	return (st.ewmaNS * (1.0 + 10.0*st.errorRate)) / weight
}

func endpointKey(ep naming.Endpoint) string {
	if ep.ID != "" {
		return ep.ID
	}
	return ep.Address
}
