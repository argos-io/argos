// Package breaker implements rolling-window Circuit Breaker governance with
// Logical (Service/Method) and Per-Endpoint isolation and /introspect snapshots.
package breaker

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
)

// State represents the finite state machine state of a circuit.
type State uint8

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// Scope selects whether the breaker tracks keys per logical Service/Method or per remote Endpoint.
type Scope uint8

const (
	ScopeLogical Scope = iota
	ScopeEndpoint
)

// Policy configures circuit breaking thresholds and recovery timing.
type Policy struct {
	Window            time.Duration
	MinRequests       int
	FailureRatio      float64
	OpenTimeout       time.Duration
	HalfOpenMaxProbes int
	Scope             Scope
	ShouldTrip        func(error) bool
}

// CircuitSnapshot is exported via Inspect() for runtime /introspect/governance.
type CircuitSnapshot struct {
	State    string `json:"state"`
	Requests int    `json:"requests"`
	Failures int    `json:"failures"`
}

type entry struct {
	state            State
	windowStart      time.Time
	reqs             int
	errs             int
	openedAt         time.Time
	halfOpenInFlight int
	halfOpenSuccess  int
}

// Breaker manages per-key rolling circuit breaker states.
type Breaker struct {
	mu      sync.Mutex
	policy  Policy
	entries map[string]*entry
}

// New creates an isolated Breaker instance with defaults for omitted Policy fields.
func New(policy Policy) *Breaker {
	if policy.Window <= 0 {
		policy.Window = 10 * time.Second
	}
	if policy.MinRequests <= 0 {
		policy.MinRequests = 10
	}
	if policy.FailureRatio <= 0 || policy.FailureRatio > 1 {
		policy.FailureRatio = 0.5
	}
	if policy.OpenTimeout <= 0 {
		policy.OpenTimeout = 5 * time.Second
	}
	if policy.HalfOpenMaxProbes <= 0 {
		policy.HalfOpenMaxProbes = 1
	}
	if policy.ShouldTrip == nil {
		policy.ShouldTrip = defaultShouldTrip
	}
	return &Breaker{
		policy:  policy,
		entries: make(map[string]*entry),
	}
}

func defaultShouldTrip(err error) bool {
	if err == nil {
		return false
	}
	switch errors.CodeOf(err) {
	case errors.CodeOK,
		errors.CodeCanceled,
		errors.CodeInvalidArgument,
		errors.CodeNotFound,
		errors.CodeAlreadyExists,
		errors.CodePermissionDenied,
		errors.CodeFailedPrecondition,
		errors.CodeUnauthenticated:
		return false
	default:
		return true
	}
}

func (b *Breaker) getOrCreateLocked(key string, now time.Time) *entry {
	e, ok := b.entries[key]
	if !ok {
		e = &entry{state: StateClosed, windowStart: now}
		b.entries[key] = e
	}
	return e
}

// StateOf returns the current State for key (taking Open -> HalfOpen cooldown expiry into account).
func (b *Breaker) StateOf(key string) State {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok {
		return StateClosed
	}
	if e.state == StateOpen && now.Sub(e.openedAt) >= b.policy.OpenTimeout {
		return StateHalfOpen
	}
	return e.state
}

// Allow checks whether a call for key may proceed.
func (b *Breaker) Allow(key string) error {
	if key == "" {
		key = "default"
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()

	e := b.getOrCreateLocked(key, now)
	switch e.state {
	case StateClosed:
		if now.Sub(e.windowStart) >= b.policy.Window {
			e.windowStart = now
			e.reqs = 0
			e.errs = 0
		}
		return nil
	case StateOpen:
		elapsed := now.Sub(e.openedAt)
		if elapsed >= b.policy.OpenTimeout {
			e.state = StateHalfOpen
			e.halfOpenInFlight = 1
			e.halfOpenSuccess = 0
			return nil
		}
		rem := b.policy.OpenTimeout - elapsed
		return errors.Newf(errors.CodeUnavailable, "circuit breaker open for %s", key).
			WithDomain(errors.DomainFramework).
			WithRetryable(true).
			WithRetryAfter(rem).
			WithRemediation("Wait for circuit breaker cooldown or route traffic to another endpoint.")
	case StateHalfOpen:
		if e.halfOpenInFlight >= b.policy.HalfOpenMaxProbes {
			return errors.Newf(errors.CodeUnavailable, "circuit breaker half-open probes saturated for %s", key).
				WithDomain(errors.DomainFramework).
				WithRetryable(true).
				WithRetryAfter(100 * time.Millisecond)
		}
		e.halfOpenInFlight++
		return nil
	default:
		return nil
	}
}

// Record updates breaker metrics/transitions for key with call outcome err.
func (b *Breaker) Record(key string, err error) {
	if key == "" {
		key = "default"
	}
	now := time.Now()
	tripped := b.policy.ShouldTrip(err)

	b.mu.Lock()
	defer b.mu.Unlock()

	e := b.getOrCreateLocked(key, now)
	switch e.state {
	case StateClosed:
		if now.Sub(e.windowStart) >= b.policy.Window {
			e.windowStart = now
			e.reqs = 0
			e.errs = 0
		}
		e.reqs++
		if tripped {
			e.errs++
		}
		if e.reqs >= b.policy.MinRequests && float64(e.errs)/float64(e.reqs) >= b.policy.FailureRatio {
			e.state = StateOpen
			e.openedAt = now
			e.halfOpenInFlight = 0
			e.halfOpenSuccess = 0
		}
	case StateHalfOpen:
		if e.halfOpenInFlight > 0 {
			e.halfOpenInFlight--
		}
		if tripped {
			e.state = StateOpen
			e.openedAt = now
			e.halfOpenInFlight = 0
			e.halfOpenSuccess = 0
			return
		}
		e.halfOpenSuccess++
		if e.halfOpenSuccess >= b.policy.HalfOpenMaxProbes {
			e.state = StateClosed
			e.windowStart = now
			e.reqs = 0
			e.errs = 0
			e.halfOpenInFlight = 0
			e.halfOpenSuccess = 0
		}
	}
}

// Interceptor returns a pipeline.Interceptor enforcing this Breaker on Unary and Stream calls.
func (b *Breaker) Interceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				key := b.keyFrom(ctx, req)
				if err := b.Allow(key); err != nil {
					return nil, err
				}
				resp, err := next(ctx, req)
				b.Record(key, err)
				return resp, err
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				key := b.keyFrom(ctx, nil)
				if err := b.Allow(key); err != nil {
					return err
				}
				err := next(ctx, s)
				b.Record(key, err)
				return err
			}
		},
	}
}

func (b *Breaker) keyFrom(ctx context.Context, req *message.Envelope) string {
	ci, ok := pipeline.CallInfoFromContext(ctx)
	if b.policy.Scope == ScopeEndpoint && ok && ci.Endpoint != nil && ci.Endpoint.Address != "" {
		return ci.Endpoint.Address
	}
	if ok && ci.FullMethod() != "/" && ci.FullMethod() != "" {
		return ci.FullMethod()
	}
	if req != nil && (req.Service != "" || req.Method != "") {
		return req.Service + "/" + req.Method
	}
	return "default"
}

// Inspect returns a thread-safe snapshot of all tracked circuits for /introspect/governance.
func (b *Breaker) Inspect() any {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]CircuitSnapshot, len(b.entries))
	for k, e := range b.entries {
		st := e.state
		if st == StateOpen && now.Sub(e.openedAt) >= b.policy.OpenTimeout {
			st = StateHalfOpen
		}
		out[k] = CircuitSnapshot{
			State:    st.String(),
			Requests: e.reqs,
			Failures: e.errs,
		}
	}
	return map[string]any{
		"window":       b.policy.Window.String(),
		"open_timeout": b.policy.OpenTimeout.String(),
		"circuits":     maps.Clone(out),
	}
}

// Descriptor returns the static plugin.Descriptor registering the standard breaker filter factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindInterceptor, Name: "breaker"},
		Version:     "0.1.0",
		Description: "Standard zero-dep rolling-window circuit breaker filter",
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return &filterPlugin{defaultPolicy: policyFromDecoder(cfg)}, nil
		},
	}
}

type filterPlugin struct {
	defaultPolicy Policy
	mu            sync.RWMutex
	instances     []*Breaker
}

func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p := fp.defaultPolicy
	if cfg != nil {
		p = policyFromDecoder(cfg)
	}
	br := New(p)
	fp.mu.Lock()
	fp.instances = append(fp.instances, br)
	fp.mu.Unlock()
	return br.Interceptor(), nil
}

func (fp *filterPlugin) Inspect() any {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	if len(fp.instances) == 1 {
		return fp.instances[0].Inspect()
	}
	out := make([]any, len(fp.instances))
	for i, br := range fp.instances {
		out[i] = br.Inspect()
	}
	return out
}

func policyFromDecoder(cfg config.Decoder) Policy {
	var p Policy
	if cfg == nil {
		return p
	}
	p.Window = cfg.Duration("window", 0)
	p.MinRequests = cfg.Int("min_requests", 0)
	p.OpenTimeout = cfg.Duration("open_timeout", 0)
	p.HalfOpenMaxProbes = cfg.Int("half_open_max_probes", 0)
	if v, ok := cfg.Get("failure_ratio"); ok {
		if f, ok := v.(float64); ok {
			p.FailureRatio = f
		}
	}
	if cfg.String("scope", "") == "endpoint" {
		p.Scope = ScopeEndpoint
	}
	return p
}
