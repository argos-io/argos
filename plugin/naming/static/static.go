// Package static provides zero-dependency static Endpoint discovery,
// RoundRobin, and P2C-EWMA LoadBalancers.
package static

import (
	"context"
	stderrors "errors"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
)

type staticWatcher struct {
	ch     chan naming.Event
	mu     sync.Mutex
	closed bool
}

func (w *staticWatcher) send(eps []naming.Endpoint) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	// Replace any stale unread snapshot so the 1-slot buffer always holds the latest state.
	select {
	case <-w.ch:
	default:
	}
	w.ch <- naming.Event{Endpoints: eps}
}

func (w *staticWatcher) close() {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.ch)
	}
	w.mu.Unlock()
}

// Registry is an immutable/updatable in-process static endpoint registry.
type Registry struct {
	mu       sync.RWMutex
	targets  map[string][]naming.Endpoint
	watchers map[string][]*staticWatcher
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
	return &Registry{
		targets:  cp,
		watchers: make(map[string][]*staticWatcher),
	}
}

// Set atomically updates endpoints for target and notifies active Watch subscribers.
func (r *Registry) Set(target string, eps []naming.Endpoint) {
	if r == nil {
		return
	}
	list := make([]naming.Endpoint, len(eps))
	for i, ep := range eps {
		list[i] = ep.Clone()
	}
	r.mu.Lock()
	if r.targets == nil {
		r.targets = make(map[string][]naming.Endpoint)
	}
	r.targets[target] = list
	defer r.mu.Unlock()
	subs := r.watchers[target]

	for _, w := range subs {
		cp := make([]naming.Endpoint, len(list))
		for i, ep := range list {
			cp[i] = ep.Clone()
		}
		w.send(cp)
	}
}

func (r *Registry) Resolve(_ context.Context, target string) ([]naming.Endpoint, error) {
	if r == nil {
		return []naming.Endpoint{{Address: target}}, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.resolveLocked(target)
}

func (r *Registry) resolveLocked(target string) ([]naming.Endpoint, error) {
	eps, ok := r.targets[target]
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
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		r = NewRegistry(nil)
	}
	canceled := ctx.Err() != nil
	r.mu.Lock()
	eps, err := r.resolveLocked(target)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	w := &staticWatcher{ch: make(chan naming.Event, 1)}
	w.ch <- naming.Event{Endpoints: eps}
	if canceled {
		r.mu.Unlock()
		w.close()
		return w.ch, nil
	}
	if r.watchers == nil {
		r.watchers = make(map[string][]*staticWatcher)
	}
	r.watchers[target] = append(r.watchers[target], w)
	r.mu.Unlock()
	context.AfterFunc(ctx, func() {
		if r != nil {
			r.mu.Lock()
			list := r.watchers[target]
			for i, candidate := range list {
				if candidate == w {
					r.watchers[target] = slices.Delete(list, i, i+1)
					break
				}
			}
			r.mu.Unlock()
		}
		w.close()
	})
	return w.ch, nil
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

	p.mu.Lock()
	now := time.Now()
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
	if isCanceledError(fb.Err) {
		return
	}
	key := endpointKey(fb.Endpoint)
	if key == "" {
		return
	}
	const alpha = 0.25
	lat := math.Max(float64(fb.Latency.Nanoseconds()), 1)
	errSample := 0.0
	if isEndpointFailure(fb) {
		errSample = 1.0
	}

	p.mu.Lock()
	now := time.Now()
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

func isCanceledError(err error) bool {
	if err == nil {
		return false
	}
	if stderrors.Is(err, context.Canceled) {
		return true
	}
	return errors.CodeOf(err) == errors.CodeCanceled
}

func isEndpointFailure(fb naming.Feedback) bool {
	if fb.Err == nil {
		return false
	}
	if fb.Retryable || errors.IsRetryable(fb.Err) {
		return true
	}
	switch errors.CodeOf(fb.Err) {
	case errors.CodeUnavailable,
		errors.CodeDeadlineExceeded,
		errors.CodeInternal,
		errors.CodeResourceExhausted,
		errors.CodeUnknown,
		errors.CodeDataLoss:
		return true
	default:
		return false
	}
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

type vnode struct {
	hash uint64
	idx  int
}

type chRingCache struct {
	keys []string
	ring []vnode
}

// ConsistentHash implements stateful request affinity LoadBalancer using FNV-1a virtual nodes
// with an atomic cached sorted virtual-node ring keyed by endpoint snapshot.
type ConsistentHash struct {
	metaKey  string
	replicas int
	rr       RoundRobin
	cache    atomic.Pointer[chRingCache]
}

var _ naming.LoadBalancer = (*ConsistentHash)(nil)

// NewConsistentHash builds a ConsistentHash LB hashing meta.Get(metaKey) across endpoints.
func NewConsistentHash(metaKey string, replicas int) *ConsistentHash {
	if replicas <= 0 {
		replicas = 32
	}
	return &ConsistentHash{metaKey: metaKey, replicas: replicas}
}

func ringMatchesEndpoints(snap *chRingCache, endpoints []naming.Endpoint) bool {
	if snap == nil || len(snap.keys) != len(endpoints) {
		return false
	}
	for i, ep := range endpoints {
		if snap.keys[i] != endpointKey(ep) {
			return false
		}
	}
	return true
}

func (c *ConsistentHash) getOrBuildRing(endpoints []naming.Endpoint) []vnode {
	if snap := c.cache.Load(); ringMatchesEndpoints(snap, endpoints) {
		return snap.ring
	}
	reps := c.replicas
	if reps <= 0 {
		reps = 32
	}
	keys := make([]string, len(endpoints))
	ring := make([]vnode, 0, len(endpoints)*reps)
	for idx, ep := range endpoints {
		base := endpointKey(ep)
		keys[idx] = base
		for rep := 0; rep < reps; rep++ {
			ring = append(ring, vnode{
				hash: fnv1a64(base + "#" + strconv.Itoa(rep)),
				idx:  idx,
			})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		if ring[i].hash != ring[j].hash {
			return ring[i].hash < ring[j].hash
		}
		return ring[i].idx < ring[j].idx
	})
	c.cache.Store(&chRingCache{keys: keys, ring: ring})
	return ring
}

func (c *ConsistentHash) Pick(ctx context.Context, meta message.Metadata, endpoints []naming.Endpoint) (naming.Endpoint, error) {
	if len(endpoints) == 0 {
		return naming.Endpoint{}, errors.New(errors.CodeUnavailable, "no endpoints available").WithRetryable(true)
	}
	key := meta.Get(c.metaKey)
	if key == "" {
		return c.rr.Pick(ctx, meta, endpoints)
	}

	ring := c.getOrBuildRing(endpoints)
	targetHash := fnv1a64(key)
	pos := sort.Search(len(ring), func(i int) bool {
		return ring[i].hash >= targetHash
	})
	if pos < len(ring) {
		return endpoints[ring[pos].idx], nil
	}
	return endpoints[ring[0].idx], nil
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
