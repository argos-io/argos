// Package ratelimit implements a thread-safe token bucket and concurrency cap
// Filter supporting hot reload via plugin.Reloader and /introspect snapshots.
package ratelimit

import (
	"container/list"
	"context"
	"math"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

const (
	// maxRetryAfter caps the RetryAfter hint advertised on token exhaustion.
	maxRetryAfter = time.Hour
	// DefaultMaxKeys caps per-key buckets via LRU eviction.
	DefaultMaxKeys = 10_000
	// DefaultIdleTTL evicts inactive per-key buckets after this idle period.
	DefaultIdleTTL = 10 * time.Minute
)

// Policy configures token-bucket QPS, concurrency limits, and optional per-key bounds.
type Policy struct {
	Rate          float64       // Tokens per second (<= 0 disables token bucket).
	Burst         int           // Bucket capacity (>= 1 when Rate > 0).
	MaxConcurrent int           // Max active in-flight calls (<= 0 disables concurrency cap).
	MaxKeys       int           // Max tracked keys for per-key limiting before LRU eviction (default 10000).
	IdleTTL       time.Duration // Evict idle per-key buckets after this duration (default 10m).
	// KeyFunc, when non-nil, partitions rate/concurrency limits per extracted key
	// inside Interceptor(). Returning "" falls back to the shared default bucket.
	KeyFunc func(ctx context.Context, req *message.Envelope) string
}

type bucketState struct {
	key        string
	tokens     float64
	last       time.Time
	inFlight   int
	lastAccess time.Time
	active     bool
	lruElem    *list.Element
}

func hardKeyCap(maxKeys int) int {
	if maxKeys > math.MaxInt/2 {
		return math.MaxInt
	}
	return maxKeys * 2
}

// Limiter enforces Policy atomically and safely across goroutines.
// It supports both a zero-allocation shared bucket (Allow) and bounded per-key
// buckets with LRU + idle TTL eviction (AllowKey / Policy.KeyFunc).
type Limiter struct {
	mu        sync.Mutex
	policy    Policy
	def       bucketState
	entries   map[string]*bucketState
	idleLRU   *list.List
	activeLRU *list.List
	allowed   int64
	rejected  int64
}

func normalizePolicy(policy Policy) Policy {
	if math.IsNaN(policy.Rate) || math.IsInf(policy.Rate, 0) || policy.Rate <= 0 {
		policy.Rate = 0
	}
	if policy.Burst < 0 {
		policy.Burst = 0
	}
	if policy.Rate > 0 && policy.Burst <= 0 {
		policy.Burst = 1
	}
	if policy.MaxConcurrent < 0 {
		policy.MaxConcurrent = 0
	}
	if policy.MaxKeys <= 0 {
		policy.MaxKeys = DefaultMaxKeys
	}
	if policy.IdleTTL <= 0 {
		policy.IdleTTL = DefaultIdleTTL
	}
	return policy
}

// New constructs an isolated Limiter.
func New(policy Policy) *Limiter {
	p := normalizePolicy(policy)
	now := time.Now()
	return &Limiter{
		policy: p,
		def: bucketState{
			tokens:     float64(p.Burst),
			last:       now,
			lastAccess: now,
		},
		entries:   make(map[string]*bucketState),
		idleLRU:   list.New(),
		activeLRU: list.New(),
	}
}

// UpdatePolicy hot-swaps the rate and concurrency parameters without losing current bucket headroom.
func (l *Limiter) UpdatePolicy(policy Policy) {
	policy = normalizePolicy(policy)
	l.mu.Lock()
	now := time.Now()
	prevRate := l.policy.Rate
	if policy.KeyFunc == nil {
		policy.KeyFunc = l.policy.KeyFunc
	}
	l.refillBucketLocked(&l.def, now)
	for _, b := range l.entries {
		l.refillBucketLocked(b, now)
	}
	l.policy = policy
	adjust := func(b *bucketState) {
		if prevRate <= 0 && policy.Rate > 0 {
			b.tokens = float64(policy.Burst)
		} else if policy.Burst > 0 && b.tokens > float64(policy.Burst) {
			b.tokens = float64(policy.Burst)
		}
	}
	adjust(&l.def)
	for _, b := range l.entries {
		adjust(b)
	}
	l.evictLocked(now, 0)
	l.mu.Unlock()
}

// Reload implements plugin.Reloader for dynamic limit tuning. cfg fully replaces the
// current Policy (absent keys reset to zero); malformed values return a canonical
// CodeInvalidArgument error and leave the current Policy untouched.
func (l *Limiter) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(Policy{}, cfg)
	if err != nil {
		return err
	}
	l.UpdatePolicy(p)
	return nil
}

func (l *Limiter) refillBucketLocked(b *bucketState, now time.Time) {
	if l.policy.Rate <= 0 {
		b.last = now
		return
	}
	if now.After(b.last) {
		elapsed := now.Sub(b.last).Seconds()
		b.tokens += elapsed * l.policy.Rate
		burst := float64(max(1, l.policy.Burst))
		if b.tokens > burst {
			b.tokens = burst
		}
		b.last = now
	}
}

func (l *Limiter) syncActiveLocked(b *bucketState) {
	if b.lruElem == nil || l.entries[b.key] != b {
		return
	}
	want := b.inFlight > 0
	if want == b.active {
		if want {
			l.activeLRU.MoveToFront(b.lruElem)
		} else {
			l.idleLRU.MoveToFront(b.lruElem)
		}
		return
	}
	if b.active {
		l.activeLRU.Remove(b.lruElem)
		b.active = false
		b.lruElem = l.idleLRU.PushFront(b)
	} else {
		l.idleLRU.Remove(b.lruElem)
		b.active = true
		b.lruElem = l.activeLRU.PushFront(b)
	}
}

func (l *Limiter) evictLocked(now time.Time, reserve int) {
	if len(l.entries) == 0 {
		return
	}
	maxAllowed := max(0, l.policy.MaxKeys-reserve)
	hardAllowed := max(0, hardKeyCap(l.policy.MaxKeys)-reserve)
	// 1. Evict idle buckets past IdleTTL in O(evicted) time.
	for el := l.idleLRU.Back(); el != nil; {
		prev := el.Prev()
		b := el.Value.(*bucketState)
		if now.Sub(b.lastAccess) < l.policy.IdleTTL {
			break
		}
		l.idleLRU.Remove(el)
		b.lruElem = nil
		delete(l.entries, b.key)
		el = prev
	}
	// 2. Enforce MaxKeys by evicting least-recently-used idle buckets first.
	for len(l.entries) > maxAllowed && l.idleLRU.Len() > 0 {
		el := l.idleLRU.Back()
		b := el.Value.(*bucketState)
		l.idleLRU.Remove(el)
		b.lruElem = nil
		delete(l.entries, b.key)
	}
	// 3. Enforce hard upper bound (2 * MaxKeys) even when all tracked keys are active.
	for len(l.entries) > hardAllowed && l.activeLRU.Len() > 0 {
		el := l.activeLRU.Back()
		b := el.Value.(*bucketState)
		l.activeLRU.Remove(el)
		b.lruElem = nil
		delete(l.entries, b.key)
	}
}

func (l *Limiter) getOrCreateBucketLocked(key string, now time.Time) *bucketState {
	if b, ok := l.entries[key]; ok {
		b.lastAccess = now
		if b.lruElem != nil {
			if b.active {
				l.activeLRU.MoveToFront(b.lruElem)
			} else {
				l.idleLRU.MoveToFront(b.lruElem)
			}
		}
		return b
	}
	l.evictLocked(now, 1)
	b := &bucketState{
		key:        key,
		tokens:     float64(l.policy.Burst),
		last:       now,
		lastAccess: now,
	}
	b.lruElem = l.idleLRU.PushFront(b)
	l.entries[key] = b
	return b
}

// Allow attempts to acquire a token and concurrency slot on the shared default bucket.
// When permitted, callers MUST invoke the returned release function upon completion.
func (l *Limiter) Allow() (release func(), retryAfter time.Duration, ok bool) {
	return l.AllowKey("")
}

// AllowKey attempts to acquire a token and concurrency slot for key (empty key uses
// the shared default bucket). Per-key state is bounded by Policy.MaxKeys and Policy.IdleTTL.
// When permitted, callers MUST invoke the returned release function upon completion.
func (l *Limiter) AllowKey(key string) (release func(), retryAfter time.Duration, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()

	var b *bucketState
	if key == "" {
		b = &l.def
	} else {
		b = l.getOrCreateBucketLocked(key, now)
	}

	if l.policy.MaxConcurrent > 0 && b.inFlight >= l.policy.MaxConcurrent {
		l.rejected++
		return nil, 50 * time.Millisecond, false
	}

	if l.policy.Rate > 0 {
		l.refillBucketLocked(b, now)
		if b.tokens < 1.0 {
			waitNanos := (1.0 - b.tokens) / l.policy.Rate * float64(time.Second)
			// Clamp in the float domain: tiny rates would overflow time.Duration.
			wait := maxRetryAfter
			if waitNanos < float64(maxRetryAfter) {
				wait = time.Duration(waitNanos)
			}
			if wait < time.Millisecond {
				wait = time.Millisecond
			}
			l.rejected++
			return nil, wait, false
		}
		b.tokens -= 1.0
	}

	b.inFlight++
	if key != "" {
		l.syncActiveLocked(b)
	}
	l.allowed++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			now := time.Now()
			if b.inFlight > 0 {
				b.inFlight--
			}
			b.lastAccess = now
			if key != "" {
				l.syncActiveLocked(b)
			}
			l.mu.Unlock()
		})
	}, 0, true
}

func (l *Limiter) keyFor(ctx context.Context, req *message.Envelope) string {
	l.mu.Lock()
	fn := l.policy.KeyFunc
	l.mu.Unlock()
	if fn == nil {
		return ""
	}
	return fn(ctx, req)
}

func (l *Limiter) streamKeyFor(ctx context.Context, s pipeline.Stream) string {
	l.mu.Lock()
	fn := l.policy.KeyFunc
	l.mu.Unlock()
	if fn == nil {
		return ""
	}
	var meta message.Metadata
	if head, ok := transport.StreamHeadFromContext(ctx); ok && len(head.Headers) > 0 {
		meta = head.Headers.Clone()
	}
	if s != nil {
		if sm := s.Meta(); len(sm) > 0 {
			if meta == nil {
				meta = sm.Clone()
			} else {
				for k, vals := range sm {
					meta.Set(k, vals...)
				}
			}
		}
	}
	env := &message.Envelope{
		Pattern: message.PatternBidiStream,
		Meta:    message.EnsureMetadata(meta),
	}
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok {
		env.Service = ci.Service
		env.Method = ci.Method
		if ci.Pattern != 0 {
			env.Pattern = ci.Pattern
		}
		if ci.Session != nil {
			env.Session = ci.Session
		}
	}
	if env.Session == nil && s != nil {
		env.Session = s.Session()
	}
	return fn(ctx, env)
}

// Interceptor returns a pipeline.Interceptor enforcing this Limiter on Unary and Stream calls.
func (l *Limiter) Interceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				release, wait, ok := l.AllowKey(l.keyFor(ctx, req))
				if !ok {
					return nil, errors.New(errors.CodeResourceExhausted, "rate limit exceeded").
						WithDomain(errors.DomainFramework).
						WithRetryable(true).
						WithRetryAfter(wait).
						WithRemediation("Back off and retry after RetryAfter duration.")
				}
				defer release()
				return next(ctx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				release, wait, ok := l.AllowKey(l.streamKeyFor(ctx, s))
				if !ok {
					return errors.New(errors.CodeResourceExhausted, "concurrency/rate limit exceeded").
						WithDomain(errors.DomainFramework).
						WithRetryable(true).
						WithRetryAfter(wait).
						WithRemediation("Back off and retry after RetryAfter duration.")
				}
				defer release()
				return next(ctx, s)
			}
		},
	}
}

// Inspect exports current limiter configuration and counters for /introspect/governance.
func (l *Limiter) Inspect() any {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.evictLocked(now, 0)
	l.refillBucketLocked(&l.def, now)
	return map[string]any{
		"rate":           l.policy.Rate,
		"burst":          l.policy.Burst,
		"max_concurrent": l.policy.MaxConcurrent,
		"tokens":         l.def.tokens,
		"in_flight":      l.def.inFlight,
		"tracked_keys":   len(l.entries),
		"allowed":        l.allowed,
		"rejected":       l.rejected,
	}
}

var ratelimitConfigSchema = []byte(`{
  "type": "object",
  "properties": {
    "rate": {"type": "number", "x-mutability": "dynamic", "description": "Replenished tokens per second (0 disables the token bucket)."},
    "burst": {"type": "integer", "x-mutability": "dynamic", "description": "Maximum token bucket burst capacity."},
    "max_concurrent": {"type": "integer", "x-mutability": "dynamic", "description": "Maximum active concurrent calls (0 disables the concurrency cap)."},
    "max_keys": {"type": "integer", "default": 10000, "x-mutability": "dynamic", "description": "Maximum tracked per-key buckets before LRU eviction."},
    "idle_ttl": {"type": "string", "default": "10m0s", "x-mutability": "dynamic", "description": "Idle TTL after which inactive per-key buckets are evicted."}
  }
}`)

// Descriptor returns the static plugin.Descriptor registering the standard ratelimit filter factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindInterceptor, Name: "ratelimit"},
		Version:      "0.1.0",
		Description:  "Standard zero-dep token bucket and concurrency rate limiter",
		ConfigPrefix: "interceptor.ratelimit",
		ConfigSchema: append([]byte(nil), ratelimitConfigSchema...),
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			p, err := policyFromDecoder(Policy{}, cfg)
			if err != nil {
				return nil, err
			}
			return &filterPlugin{
				defaultPolicy:  p,
				defaultLimiter: New(p),
			}, nil
		},
	}
}

type filterPlugin struct {
	mu             sync.RWMutex
	defaultPolicy  Policy
	defaultLimiter *Limiter
	instances      []*filter
}

var (
	_ plugin.FilterProvider = (*filterPlugin)(nil)
	_ plugin.FilterFactory  = (*filterPlugin)(nil)
	_ plugin.Reloader       = (*filterPlugin)(nil)
	_ plugin.Inspector      = (*filterPlugin)(nil)
)

func (fp *filterPlugin) basePolicy() Policy {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.defaultPolicy
}

// Filters implements plugin.FilterProvider on StageServer at PriorityRateLimit.
func (fp *filterPlugin) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "ratelimit",
			Plugin:      "interceptor/ratelimit",
			Priority:    pipeline.PriorityRateLimit,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Interceptor: fp.defaultLimiter.Interceptor(),
		},
	}
}

// Reload implements plugin.Reloader, updating plugin defaults and the default FilterProvider limiter.
func (fp *filterPlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(Policy{}, cfg)
	if err != nil {
		return err
	}
	fp.mu.Lock()
	fp.defaultPolicy = p
	def := fp.defaultLimiter
	fp.mu.Unlock()
	if def != nil {
		def.UpdatePolicy(p)
	}
	return nil
}

// NewFilter creates a Limiter-backed filter. Per-rule cfg keys overlay the plugin-level defaults.
func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p, err := policyFromDecoder(fp.basePolicy(), cfg)
	if err != nil {
		return nil, err
	}
	lim := New(p)
	f := &filter{owner: fp, lim: lim, ic: lim.Interceptor()}
	fp.mu.Lock()
	fp.instances = append(fp.instances, f)
	fp.mu.Unlock()
	return f, nil
}

func (fp *filterPlugin) remove(f *filter) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	for i, cur := range fp.instances {
		if cur == f {
			fp.instances = append(fp.instances[:i], fp.instances[i+1:]...)
			return
		}
	}
}

func (fp *filterPlugin) Inspect() any {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	if len(fp.instances) == 1 {
		return fp.instances[0].lim.Inspect()
	}
	out := make([]any, len(fp.instances))
	for i, f := range fp.instances {
		out[i] = f.lim.Inspect()
	}
	return out
}

// filter is the managed Interceptor handed to *app.App. It implements plugin.Reloader
// so config changes retune the existing Limiter in place (no new instance per reload),
// plugin.Inspector for /introspect, and plugin.Stopper so retired filters are dropped
// from the owning plugin's instance list.
type filter struct {
	owner *filterPlugin
	lim   *Limiter
	ic    pipeline.Interceptor
}

var (
	_ pipeline.Interceptor = (*filter)(nil)
	_ plugin.Reloader      = (*filter)(nil)
	_ plugin.Inspector     = (*filter)(nil)
	_ plugin.Stopper       = (*filter)(nil)
)

func (f *filter) WrapUnary(next pipeline.Handler) pipeline.Handler { return f.ic.WrapUnary(next) }

func (f *filter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return f.ic.WrapStream(next)
}

// Reload validates cfg (overlaid on the plugin defaults) and swaps the policy in place.
func (f *filter) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(f.owner.basePolicy(), cfg)
	if err != nil {
		return err
	}
	f.lim.UpdatePolicy(p)
	return nil
}

func (f *filter) Inspect() any { return f.lim.Inspect() }

func (f *filter) Stop(context.Context) error {
	f.owner.remove(f)
	return nil
}

// policyFromDecoder overlays keys present in cfg onto base, rejecting malformed values
// with a canonical CodeInvalidArgument error.
func policyFromDecoder(base Policy, cfg config.Decoder) (Policy, error) {
	p := base
	if cfg == nil {
		return p, nil
	}
	if f, ok, err := cfgval.Float(cfg, "rate"); err != nil {
		return Policy{}, err
	} else if ok {
		if f < 0 {
			return Policy{}, cfgval.Invalid("rate", "must not be negative (0 disables the token bucket)")
		}
		p.Rate = f
	}
	if n, ok, err := cfgval.Int(cfg, "burst"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("burst", "must not be negative")
		}
		p.Burst = n
	}
	if n, ok, err := cfgval.Int(cfg, "max_concurrent"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("max_concurrent", "must not be negative (0 disables the concurrency cap)")
		}
		p.MaxConcurrent = n
	}
	if n, ok, err := cfgval.Int(cfg, "max_keys"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("max_keys", "must not be negative")
		}
		p.MaxKeys = n
	}
	if d, ok, err := cfgval.Duration(cfg, "idle_ttl"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("idle_ttl", "must not be negative")
		}
		p.IdleTTL = d
	}
	return p, nil
}
