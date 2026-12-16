// Package static provides zero-dependency static Endpoint discovery,
// RoundRobin, and P2C-EWMA LoadBalancers.
package static

import (
	"context"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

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
//
// Penalties decay over time: with no new feedback, an endpoint's latency
// EWMA relaxes toward the neutral baseline and its error rate toward zero
// with time constant PenaltyDecay, so an endpoint avoided after failures is
// eventually probed again. Stats not updated for StatsTTL are pruned, which
// drops endpoints that disappeared from discovery.
type P2CEWMA struct {
	mu        sync.Mutex
	stats     map[string]*ewmaStat
	decay     time.Duration
	ttl       time.Duration
	lastPrune time.Time
}

type ewmaStat struct {
	ewmaNS    float64
	errorRate float64
	updated   time.Time
}

const (
	// p2cNeutralNS is the cost baseline (1ms) for unseen or fully decayed endpoints.
	p2cNeutralNS = 1e6
	// DefaultP2CPenaltyDecay is the default time constant of penalty decay.
	DefaultP2CPenaltyDecay = 10 * time.Second
	// DefaultP2CStatsTTL is the default idle time after which stats are pruned.
	DefaultP2CStatsTTL = 5 * time.Minute
)

// P2COption customizes a P2CEWMA load balancer.
type P2COption func(*P2CEWMA)

// WithPenaltyDecay sets the time constant with which latency/error penalties
// decay toward the neutral baseline in the absence of feedback (default 10s).
func WithPenaltyDecay(d time.Duration) P2COption {
	return func(p *P2CEWMA) {
		if d > 0 {
			p.decay = d
		}
	}
}

// WithStatsTTL sets how long per-endpoint stats are kept without feedback
// before being pruned (default 5m).
func WithStatsTTL(d time.Duration) P2COption {
	return func(p *P2CEWMA) {
		if d > 0 {
			p.ttl = d
		}
	}
}

// NewP2CEWMA creates a P2C-EWMA load balancer. The zero value is also usable
// and behaves as if constructed with no options.
func NewP2CEWMA(opts ...P2COption) *P2CEWMA {
	p := &P2CEWMA{
		stats: make(map[string]*ewmaStat),
		decay: DefaultP2CPenaltyDecay,
		ttl:   DefaultP2CStatsTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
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

	now := time.Now()
	p.mu.Lock()
	p.pruneLocked(now)
	ci := p.costLocked(endpoints[i], now)
	cj := p.costLocked(endpoints[j], now)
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

	now := time.Now()
	p.mu.Lock()
	if p.stats == nil {
		p.stats = make(map[string]*ewmaStat)
	}
	st, ok := p.stats[key]
	if !ok {
		st = &ewmaStat{ewmaNS: lat, errorRate: errSample, updated: now}
		p.stats[key] = st
	} else {
		ewma, errRate := p.decayedLocked(st, now)
		st.ewmaNS = alpha*lat + (1-alpha)*ewma
		st.errorRate = alpha*errSample + (1-alpha)*errRate
		st.updated = now
	}
	p.pruneLocked(now)
	p.mu.Unlock()
}

func (p *P2CEWMA) decayTau() time.Duration {
	if p.decay <= 0 {
		return DefaultP2CPenaltyDecay
	}
	return p.decay
}

func (p *P2CEWMA) statsTTL() time.Duration {
	if p.ttl <= 0 {
		return DefaultP2CStatsTTL
	}
	return p.ttl
}

// decayedLocked returns st's latency EWMA and error rate decayed toward the
// neutral baseline for the time elapsed since its last update.
func (p *P2CEWMA) decayedLocked(st *ewmaStat, now time.Time) (ewmaNS, errorRate float64) {
	elapsed := now.Sub(st.updated)
	if elapsed <= 0 {
		return st.ewmaNS, st.errorRate
	}
	f := math.Exp(-float64(elapsed) / float64(p.decayTau()))
	return p2cNeutralNS + (st.ewmaNS-p2cNeutralNS)*f, st.errorRate * f
}

// pruneLocked drops stats idle for longer than the TTL. It sweeps at most
// once per TTL/4 to keep Pick/Report O(1) amortized.
func (p *P2CEWMA) pruneLocked(now time.Time) {
	ttl := p.statsTTL()
	if now.Sub(p.lastPrune) < ttl/4 {
		return
	}
	p.lastPrune = now
	for k, st := range p.stats {
		if now.Sub(st.updated) > ttl {
			delete(p.stats, k)
		}
	}
}

func (p *P2CEWMA) costLocked(ep naming.Endpoint, now time.Time) float64 {
	weight := float64(ep.Weight)
	if weight <= 0 {
		weight = 1
	}
	st, ok := p.stats[endpointKey(ep)]
	if !ok {
		return p2cNeutralNS / weight // 1ms neutral baseline for unseen endpoints
	}
	ewma, errRate := p.decayedLocked(st, now)
	return (ewma * (1.0 + 10.0*errRate)) / weight
}

func endpointKey(ep naming.Endpoint) string {
	if ep.ID != "" {
		return ep.ID
	}
	return ep.Address
}

// RouteRule filters endpoints by matching an incoming request header to an endpoint Metadata label.
type RouteRule struct {
	Header        string
	MatchValue    string
	EndpointLabel string
	EndpointValue string
	FallbackToAll bool
}

// MetadataRouter implements naming.Router for canary, tenant, or zone affinity routing.
type MetadataRouter struct {
	Rules []RouteRule
}

var _ naming.Router = (*MetadataRouter)(nil)

// NewMetadataRouter creates a MetadataRouter from ordered RouteRules.
func NewMetadataRouter(rules ...RouteRule) *MetadataRouter {
	return &MetadataRouter{Rules: rules}
}

func (r *MetadataRouter) Route(_ context.Context, meta message.Metadata, endpoints []naming.Endpoint) ([]naming.Endpoint, error) {
	if r == nil || len(r.Rules) == 0 || len(endpoints) == 0 {
		return endpoints, nil
	}
	for _, rule := range r.Rules {
		hv := meta.Get(rule.Header)
		if hv == "" || (rule.MatchValue != "" && hv != rule.MatchValue) {
			continue
		}
		targetVal := rule.EndpointValue
		if targetVal == "" {
			targetVal = hv
		}
		var matched []naming.Endpoint
		for _, ep := range endpoints {
			if ep.Metadata != nil && ep.Metadata[rule.EndpointLabel] == targetVal {
				matched = append(matched, ep)
			}
		}
		if len(matched) > 0 {
			return matched, nil
		}
		if !rule.FallbackToAll {
			return nil, errors.Newf(errors.CodeUnavailable,
				"no endpoints satisfy route %s=%s (label %s=%s)",
				rule.Header, hv, rule.EndpointLabel, targetVal).WithRetryable(true)
		}
		return endpoints, nil
	}
	return endpoints, nil
}

// ConsistentHash implements stateful request affinity LoadBalancer using FNV-1a virtual nodes.
type ConsistentHash struct {
	metaKey  string
	replicas int
	rr       RoundRobin
}

var _ naming.LoadBalancer = (*ConsistentHash)(nil)

// NewConsistentHash builds a ConsistentHash LB hashing meta.Get(metaKey) across endpoints.
func NewConsistentHash(metaKey string, replicas int) *ConsistentHash {
	if replicas <= 0 {
		replicas = 32
	}
	return &ConsistentHash{metaKey: metaKey, replicas: replicas}
}

func (c *ConsistentHash) Pick(ctx context.Context, meta message.Metadata, endpoints []naming.Endpoint) (naming.Endpoint, error) {
	if len(endpoints) == 0 {
		return naming.Endpoint{}, errors.New(errors.CodeUnavailable, "no endpoints available").WithRetryable(true)
	}
	key := meta.Get(c.metaKey)
	if key == "" {
		return c.rr.Pick(ctx, meta, endpoints)
	}

	targetHash := fnv1a64(key)
	var (
		bestGEIdx  = -1
		bestGEHash = ^uint64(0)
		minIdx     = 0
		minHash    = ^uint64(0)
	)
	for idx, ep := range endpoints {
		base := endpointKey(ep)
		for rep := 0; rep < c.replicas; rep++ {
			vHash := fnv1a64(base + "#" + strconv.Itoa(rep))
			if vHash < minHash {
				minHash = vHash
				minIdx = idx
			}
			if vHash >= targetHash && vHash < bestGEHash {
				bestGEHash = vHash
				bestGEIdx = idx
			}
		}
	}
	if bestGEIdx >= 0 {
		return endpoints[bestGEIdx], nil
	}
	return endpoints[minIdx], nil
}

func (c *ConsistentHash) Report(naming.Feedback) {}

func fnv1a64(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	z := h.Sum64()
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
