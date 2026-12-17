// Package retry implements idempotency-guarded exponential-backoff retries
// for Client Logical Call pipelines.
package retry

import (
	"context"
	"encoding/json"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

// Policy configures automatic retry behavior.
type Policy struct {
	MaxAttempts        int // Total attempts including the initial try (>= 1).
	InitialBackoff     time.Duration
	MaxBackoff         time.Duration
	Multiplier         float64
	JitterFraction     float64 // 0 disables jitter (useful for deterministic tests).
	AllowNonIdempotent bool
	// MaxRetryAfter caps server-provided RetryAfter hints (default 1m) so a hostile or
	// buggy peer cannot park the caller indefinitely.
	MaxRetryAfter time.Duration
	// PerAttemptTimeout bounds each individual attempt when positive.
	PerAttemptTimeout time.Duration
}

// DefaultMaxRetryAfter is applied when Policy.MaxRetryAfter is not positive.
const DefaultMaxRetryAfter = time.Minute

var retryConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"max_attempts": {
			"type": "integer",
			"minimum": 1,
			"x-mutability": "dynamic",
			"description": "Maximum total attempts including the initial try."
		},
		"initial_backoff": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Initial exponential backoff delay (e.g. \"50ms\")."
		},
		"max_backoff": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Maximum exponential backoff delay cap (e.g. \"2s\")."
		},
		"multiplier": {
			"type": "number",
			"minimum": 1,
			"x-mutability": "dynamic",
			"description": "Exponential backoff multiplier (>= 1.0)."
		},
		"jitter_fraction": {
			"type": "number",
			"minimum": 0,
			"maximum": 1,
			"x-mutability": "dynamic",
			"description": "Random jitter fraction in [0, 1] (0 disables jitter)."
		},
		"max_retry_after": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Maximum duration cap on peer RetryAfter hints (e.g. \"1m\")."
		},
		"per_attempt_timeout": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Optional timeout applied to each individual attempt (e.g. \"250ms\", or \"0\" to disable)."
		},
		"allow_non_idempotent": {
			"type": "boolean",
			"default": false,
			"x-mutability": "dynamic",
			"description": "Whether retries are permitted on operations not marked idempotent."
		}
	}
}`)

func normalizePolicy(policy Policy) Policy {
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 1
	}
	if policy.InitialBackoff <= 0 {
		policy.InitialBackoff = 50 * time.Millisecond
	}
	if policy.MaxBackoff <= 0 {
		policy.MaxBackoff = max(2*time.Second, policy.InitialBackoff)
	} else if policy.MaxBackoff < policy.InitialBackoff {
		policy.MaxBackoff = policy.InitialBackoff
	}
	if policy.Multiplier < 1.0 || math.IsNaN(policy.Multiplier) {
		policy.Multiplier = 2.0
	}
	switch {
	case math.IsNaN(policy.JitterFraction) || math.IsInf(policy.JitterFraction, -1) || policy.JitterFraction < 0:
		policy.JitterFraction = 0
	case math.IsInf(policy.JitterFraction, 1) || policy.JitterFraction > 1:
		policy.JitterFraction = 1
	}
	if policy.MaxRetryAfter <= 0 {
		policy.MaxRetryAfter = DefaultMaxRetryAfter
	}
	if policy.PerAttemptTimeout < 0 {
		policy.PerAttemptTimeout = 0
	}
	return policy
}

// ClientInterceptor returns a Logical Call pipeline.Interceptor applying Policy.
func ClientInterceptor(policy Policy) pipeline.Interceptor {
	p := normalizePolicy(policy)
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				return executeUnary(ctx, req, p, next)
			}
		},
	}
}

func executeUnary(ctx context.Context, req *message.Envelope, policy Policy, next pipeline.Handler) (*message.Envelope, error) {
	idempotent, _ := client.IdempotentFromContext(ctx)
	if !idempotent && !policy.AllowNonIdempotent {
		return next(ctx, req)
	}

	var (
		lastErr error
		timer   *time.Timer
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		attemptCtx := ctx
		var cancelAttempt context.CancelFunc
		if policy.PerAttemptTimeout > 0 {
			if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > policy.PerAttemptTimeout {
				attemptCtx, cancelAttempt = context.WithTimeout(ctx, policy.PerAttemptTimeout)
			}
		}
		// Each attempt gets its own cloned Envelope (isolating Raw and Meta) so
		// per-attempt interceptors mutating downstream cannot leak into subsequent attempts.
		resp, err := next(attemptCtx, attemptRequest(req))
		attemptTimedOut := cancelAttempt != nil && attemptCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
		if cancelAttempt != nil {
			cancelAttempt()
		}
		if err == nil {
			return resp, nil
		}
		retryable := errors.IsRetryable(err)
		if attemptTimedOut {
			ae := errors.From(err)
			err = ae
			if ae != nil && ae.Code == errors.CodeDeadlineExceeded {
				retryable = true
			}
		}
		lastErr = err
		if attempt == policy.MaxAttempts || !retryable {
			return nil, err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, errors.From(ctxErr)
		}

		delay := computeBackoff(policy, attempt, err)
		if dl, ok := ctx.Deadline(); ok {
			if time.Until(dl) <= delay {
				return nil, lastErr
			}
		}
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, errors.From(ctx.Err())
		}
	}
	return nil, lastErr
}

func attemptRequest(req *message.Envelope) *message.Envelope {
	if req == nil {
		return nil
	}
	return req.Clone()
}

// Descriptor returns the static plugin.Descriptor registering the standard retry filter provider and factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindFilter, Name: "retry"},
		Version:      "0.1.0",
		Description:  "Idempotency-guarded exponential-backoff retry filter for client logical pipelines",
		ConfigSchema: retryConfigSchema,
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			p, err := policyFromDecoder(Policy{}, cfg)
			if err != nil {
				return nil, err
			}
			np := normalizePolicy(p)
			fp := &filterPlugin{}
			fp.rawPolicy.Store(&p)
			fp.normPolicy.Store(&np)
			return fp, nil
		},
	}
}

type filterPlugin struct {
	rawPolicy  atomic.Pointer[Policy]
	normPolicy atomic.Pointer[Policy]
	mu         sync.RWMutex
	instances  []*filter
}

var (
	_ plugin.FilterProvider = (*filterPlugin)(nil)
	_ plugin.FilterFactory  = (*filterPlugin)(nil)
	_ plugin.Reloader       = (*filterPlugin)(nil)
	_ plugin.Inspector      = (*filterPlugin)(nil)
)

func (fp *filterPlugin) basePolicy() Policy {
	if p := fp.rawPolicy.Load(); p != nil {
		return *p
	}
	return Policy{}
}

func (fp *filterPlugin) activePolicy() Policy {
	if p := fp.normPolicy.Load(); p != nil {
		return *p
	}
	return normalizePolicy(Policy{})
}

func (fp *filterPlugin) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:     "retry",
			Plugin:   "interceptor/retry",
			Priority: pipeline.PriorityRetry,
			Stages:   []pipeline.Stage{pipeline.StageClientLogical},
			Interceptor: pipeline.FuncInterceptor{
				Unary: func(next pipeline.Handler) pipeline.Handler {
					return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
						return executeUnary(ctx, req, fp.activePolicy(), next)
					}
				},
			},
		},
	}
}

func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p, err := policyFromDecoder(fp.basePolicy(), cfg)
	if err != nil {
		return nil, err
	}
	np := normalizePolicy(p)
	f := &filter{owner: fp}
	f.policy.Store(&np)
	fp.mu.Lock()
	fp.instances = append(fp.instances, f)
	fp.mu.Unlock()
	return f, nil
}

func (fp *filterPlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(Policy{}, cfg)
	if err != nil {
		return err
	}
	np := normalizePolicy(p)
	fp.rawPolicy.Store(&p)
	fp.normPolicy.Store(&np)
	return nil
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
	p := fp.activePolicy()
	fp.mu.RLock()
	n := len(fp.instances)
	fp.mu.RUnlock()
	return map[string]any{
		"max_attempts":         p.MaxAttempts,
		"initial_backoff":      p.InitialBackoff.String(),
		"max_backoff":          p.MaxBackoff.String(),
		"multiplier":           p.Multiplier,
		"jitter_fraction":      p.JitterFraction,
		"max_retry_after":      p.MaxRetryAfter.String(),
		"per_attempt_timeout":  p.PerAttemptTimeout.String(),
		"allow_non_idempotent": p.AllowNonIdempotent,
		"filter_rules":         n,
	}
}

type filter struct {
	owner  *filterPlugin
	policy atomic.Pointer[Policy]
}

var (
	_ pipeline.Interceptor = (*filter)(nil)
	_ plugin.Reloader      = (*filter)(nil)
	_ plugin.Inspector     = (*filter)(nil)
	_ plugin.Stopper       = (*filter)(nil)
)

func (f *filter) currentPolicy() Policy {
	if p := f.policy.Load(); p != nil {
		return *p
	}
	return normalizePolicy(Policy{})
}

func (f *filter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		return executeUnary(ctx, req, f.currentPolicy(), next)
	}
}

func (f *filter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return next
}

func (f *filter) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(f.owner.basePolicy(), cfg)
	if err != nil {
		return err
	}
	np := normalizePolicy(p)
	f.policy.Store(&np)
	return nil
}

func (f *filter) Inspect() any {
	p := f.currentPolicy()
	return map[string]any{
		"max_attempts":         p.MaxAttempts,
		"initial_backoff":      p.InitialBackoff.String(),
		"max_backoff":          p.MaxBackoff.String(),
		"multiplier":           p.Multiplier,
		"jitter_fraction":      p.JitterFraction,
		"max_retry_after":      p.MaxRetryAfter.String(),
		"per_attempt_timeout":  p.PerAttemptTimeout.String(),
		"allow_non_idempotent": p.AllowNonIdempotent,
	}
}

func (f *filter) Stop(context.Context) error {
	f.owner.remove(f)
	return nil
}

func policyFromDecoder(base Policy, cfg config.Decoder) (Policy, error) {
	p := base
	if cfg == nil {
		return p, nil
	}
	if n, ok, err := cfgval.Int(cfg, "max_attempts"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("max_attempts", "must not be negative")
		}
		p.MaxAttempts = n
	}
	for _, item := range []struct {
		key string
		dst *time.Duration
	}{
		{"initial_backoff", &p.InitialBackoff},
		{"max_backoff", &p.MaxBackoff},
		{"max_retry_after", &p.MaxRetryAfter},
		{"per_attempt_timeout", &p.PerAttemptTimeout},
	} {
		if d, ok, err := cfgval.Duration(cfg, item.key); err != nil {
			return Policy{}, err
		} else if ok {
			if d < 0 {
				return Policy{}, cfgval.Invalid(item.key, "must not be negative")
			}
			*item.dst = d
		}
	}
	if f, ok, err := cfgval.Float(cfg, "multiplier"); err != nil {
		return Policy{}, err
	} else if ok {
		if f < 0 || (f > 0 && f < 1.0) {
			return Policy{}, cfgval.Invalid("multiplier", "must be >= 1.0 (or 0 to select default)")
		}
		p.Multiplier = f
	}
	if f, ok, err := cfgval.Float(cfg, "jitter_fraction"); err != nil {
		return Policy{}, err
	} else if ok {
		if f < 0 || f > 1 {
			return Policy{}, cfgval.Invalid("jitter_fraction", "must be within [0, 1]")
		}
		p.JitterFraction = f
	}
	if b, ok, err := decodeStrictBool(cfg, "allow_non_idempotent"); err != nil {
		return Policy{}, err
	} else if ok {
		p.AllowNonIdempotent = b
	}
	return p, nil
}

func decodeStrictBool(cfg config.Decoder, key string) (bool, bool, error) {
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return false, false, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, true, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, nil
		case "false":
			return false, true, nil
		}
	}
	return false, false, cfgval.Invalid(key, "expected a boolean")
}

// computeBackoff returns the wait before the next attempt. The exponential term is
// clamped to MaxBackoff in the float domain (before converting to time.Duration, which
// would otherwise overflow to a negative delay), jitter is applied to the backoff, and
// only then is a server RetryAfter hint (capped at MaxRetryAfter) enforced as a floor,
// guaranteeing wait >= min(RetryAfter, MaxRetryAfter).
func computeBackoff(p Policy, attempt int, err error) time.Duration {
	exp := float64(p.InitialBackoff) * math.Pow(p.Multiplier, float64(attempt-1))
	delay := p.MaxBackoff
	if !math.IsNaN(exp) && exp < float64(p.MaxBackoff) {
		delay = time.Duration(exp)
	}
	if p.JitterFraction > 0 {
		jitterRange := float64(delay) * p.JitterFraction
		delta := (rand.Float64()*2 - 1) * jitterRange
		delay = durationFromFloat(float64(delay) + delta)
	}
	if ae := errors.From(err); ae != nil && ae.RetryAfter > 0 {
		floor := min(ae.RetryAfter, p.MaxRetryAfter)
		if floor > delay {
			delay = floor
		}
	}
	return delay
}

func durationFromFloat(f float64) time.Duration {
	switch {
	case math.IsNaN(f) || f <= 0:
		return 0
	case f >= float64(math.MaxInt64):
		return time.Duration(math.MaxInt64)
	default:
		return time.Duration(f)
	}
}
