// Package ratelimit implements a thread-safe token bucket and concurrency cap
// Filter supporting hot reload via plugin.Reloader and /introspect snapshots.
package ratelimit

import (
	"context"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
)

// Policy configures token-bucket QPS and concurrent request limits.
type Policy struct {
	Rate          float64 // Tokens per second (<= 0 disables token bucket).
	Burst         int     // Bucket capacity (>= 1 when Rate > 0).
	MaxConcurrent int     // Max active in-flight calls (<= 0 disables concurrency cap).
}

// Limiter enforces Policy atomically and safely across goroutines.
type Limiter struct {
	mu       sync.Mutex
	policy   Policy
	tokens   float64
	last     time.Time
	inFlight int
	allowed  int64
	rejected int64
}

// New constructs an isolated Limiter.
func New(policy Policy) *Limiter {
	if policy.Rate > 0 && policy.Burst <= 0 {
		policy.Burst = 1
	}
	return &Limiter{
		policy: policy,
		tokens: float64(policy.Burst),
		last:   time.Now(),
	}
}

// UpdatePolicy hot-swaps the rate and concurrency parameters without losing current bucket headroom.
func (l *Limiter) UpdatePolicy(policy Policy) {
	if policy.Rate > 0 && policy.Burst <= 0 {
		policy.Burst = 1
	}
	now := time.Now()
	l.mu.Lock()
	prevRate := l.policy.Rate
	l.refillLocked(now)
	l.policy = policy
	if prevRate <= 0 && policy.Rate > 0 {
		l.tokens = float64(policy.Burst)
	} else if policy.Burst > 0 && l.tokens > float64(policy.Burst) {
		l.tokens = float64(policy.Burst)
	}
	l.mu.Unlock()
}

// Reload implements plugin.Reloader for dynamic limit tuning.
func (l *Limiter) Reload(_ context.Context, cfg config.Decoder) error {
	l.UpdatePolicy(policyFromDecoder(cfg))
	return nil
}

func (l *Limiter) refillLocked(now time.Time) {
	if l.policy.Rate <= 0 {
		l.last = now
		return
	}
	if now.After(l.last) {
		elapsed := now.Sub(l.last).Seconds()
		l.tokens += elapsed * l.policy.Rate
		burst := float64(max(1, l.policy.Burst))
		if l.tokens > burst {
			l.tokens = burst
		}
		l.last = now
	}
}

// Allow attempts to acquire a token and concurrency slot.
// When permitted, callers MUST invoke the returned release function upon completion.
func (l *Limiter) Allow() (release func(), retryAfter time.Duration, ok bool) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.policy.MaxConcurrent > 0 && l.inFlight >= l.policy.MaxConcurrent {
		l.rejected++
		return nil, 50 * time.Millisecond, false
	}

	if l.policy.Rate > 0 {
		l.refillLocked(now)
		if l.tokens < 1.0 {
			waitSec := (1.0 - l.tokens) / l.policy.Rate
			wait := time.Duration(waitSec * float64(time.Second))
			if wait < time.Millisecond {
				wait = time.Millisecond
			}
			l.rejected++
			return nil, wait, false
		}
		l.tokens -= 1.0
	}

	l.inFlight++
	l.allowed++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			if l.inFlight > 0 {
				l.inFlight--
			}
			l.mu.Unlock()
		})
	}, 0, true
}

// Interceptor returns a pipeline.Interceptor enforcing this Limiter on Unary and Stream calls.
func (l *Limiter) Interceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				release, wait, ok := l.Allow()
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
				release, wait, ok := l.Allow()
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
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refillLocked(now)
	return map[string]any{
		"rate":           l.policy.Rate,
		"burst":          l.policy.Burst,
		"max_concurrent": l.policy.MaxConcurrent,
		"tokens":         l.tokens,
		"in_flight":      l.inFlight,
		"allowed":        l.allowed,
		"rejected":       l.rejected,
	}
}

// Descriptor returns the static plugin.Descriptor registering the standard ratelimit filter factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindInterceptor, Name: "ratelimit"},
		Version:     "0.1.0",
		Description: "Standard zero-dep token bucket and concurrency rate limiter",
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return &filterPlugin{defaultPolicy: policyFromDecoder(cfg)}, nil
		},
	}
}

type filterPlugin struct {
	defaultPolicy Policy
	mu            sync.RWMutex
	instances     []*Limiter
}

func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p := fp.defaultPolicy
	if cfg != nil {
		p = policyFromDecoder(cfg)
	}
	lim := New(p)
	fp.mu.Lock()
	fp.instances = append(fp.instances, lim)
	fp.mu.Unlock()
	return lim.Interceptor(), nil
}

func (fp *filterPlugin) Inspect() any {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	if len(fp.instances) == 1 {
		return fp.instances[0].Inspect()
	}
	out := make([]any, len(fp.instances))
	for i, lim := range fp.instances {
		out[i] = lim.Inspect()
	}
	return out
}

func policyFromDecoder(cfg config.Decoder) Policy {
	var p Policy
	if cfg == nil {
		return p
	}
	if v, ok := cfg.Get("rate"); ok {
		switch tv := v.(type) {
		case float64:
			p.Rate = tv
		case int:
			p.Rate = float64(tv)
		case int64:
			p.Rate = float64(tv)
		}
	}
	p.Burst = cfg.Int("burst", 0)
	p.MaxConcurrent = cfg.Int("max_concurrent", 0)
	return p
}
