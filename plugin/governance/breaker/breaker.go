// Package breaker implements rolling-window Circuit Breaker governance with
// Logical (Service/Method) and Per-Endpoint isolation and /introspect snapshots.
package breaker

import (
	"container/list"
	"context"
	stderrors "errors"
	"maps"
	"math"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

const (
	// DefaultBuckets is the default number of sub-buckets spanning Policy.Window.
	DefaultBuckets = 10
	// DefaultMaxKeys caps tracked per-key circuits via LRU eviction.
	DefaultMaxKeys = 10_000
	// DefaultIdleTTL evicts inactive closed/cooled-down keys after this duration.
	DefaultIdleTTL = 10 * time.Minute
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

// Policy configures circuit breaking thresholds, sliding window, recovery timing, and memory bounds.
type Policy struct {
	Window            time.Duration
	Buckets           int // Sub-buckets in sliding window (default 10).
	MinRequests       int
	FailureRatio      float64
	OpenTimeout       time.Duration
	HalfOpenMaxProbes int
	MaxKeys           int           // Max tracked keys before LRU eviction (default 10000).
	IdleTTL           time.Duration // Evict inactive non-open keys after this idle time (default 10m).
	Scope             Scope
	ShouldTrip        func(error) bool
}

// CircuitSnapshot is exported via Inspect() for runtime /introspect/governance.
type CircuitSnapshot struct {
	State    string `json:"state"`
	Requests int    `json:"requests"`
	Failures int    `json:"failures"`
}

type windowBucket struct {
	id    int64
	valid bool
	reqs  int
	errs  int
}

type entry struct {
	key   string
	state State
	// gen is bumped on every state transition so outcomes of calls admitted under a
	// previous state (e.g. slow calls admitted while closed that complete after the
	// circuit moved to half-open) are never mistaken for half-open probe results.
	gen              uint64
	buckets          []windowBucket
	openedAt         time.Time
	halfOpenInFlight int
	halfOpenSuccess  int
	lastAccess       time.Time
	protected        bool
	lruElem          *list.Element
}

func hardKeyCap(maxKeys int) int {
	if maxKeys > math.MaxInt/2 {
		return math.MaxInt
	}
	return maxKeys * 2
}

func (e *entry) transitionLocked(to State, now time.Time) {
	e.state = to
	e.gen++
	e.halfOpenInFlight = 0
	e.halfOpenSuccess = 0
	switch to {
	case StateOpen:
		e.openedAt = now
	case StateClosed:
		clear(e.buckets)
	}
}

func (e *entry) addSampleLocked(bucketID int64, numBuckets int, failure bool) {
	if len(e.buckets) != numBuckets {
		e.buckets = make([]windowBucket, numBuckets)
	}
	slot := int(bucketID % int64(numBuckets))
	if slot < 0 {
		slot += numBuckets
	}
	bk := &e.buckets[slot]
	if !bk.valid || bk.id != bucketID {
		*bk = windowBucket{id: bucketID, valid: true}
	}
	bk.reqs++
	if failure {
		bk.errs++
	}
}

func (e *entry) windowTotalsLocked(bucketID int64) (reqs, errs int) {
	n := int64(len(e.buckets))
	if n == 0 {
		return 0, 0
	}
	minID := bucketID - n + 1
	for i := range e.buckets {
		bk := &e.buckets[i]
		if bk.valid && bk.id >= minID && bk.id <= bucketID {
			reqs += bk.reqs
			errs += bk.errs
		}
	}
	return reqs, errs
}

// outcome classifies a completed call for breaker accounting.
type outcome uint8

const (
	outcomeSuccess outcome = iota
	outcomeFailure
	// outcomeNeutral releases any held probe slot without counting success or failure
	// (used for caller-initiated cancellation which says nothing about backend health).
	outcomeNeutral
)

// Breaker manages per-key sliding-window circuit breaker states bounded by LRU & idle TTL.
type Breaker struct {
	mu         sync.Mutex
	policy     Policy
	epoch      time.Time
	numBuckets int
	bucketDur  time.Duration
	entries    map[string]*entry
	idleLRU    *list.List
	activeLRU  *list.List
}

// New creates an isolated Breaker instance with defaults for omitted Policy fields.
func New(policy Policy) *Breaker {
	p := normalize(policy)
	nb, bd := computeBuckets(p)
	return &Breaker{
		policy:     p,
		epoch:      time.Now(),
		numBuckets: nb,
		bucketDur:  bd,
		entries:    make(map[string]*entry),
		idleLRU:    list.New(),
		activeLRU:  list.New(),
	}
}

func computeBuckets(p Policy) (int, time.Duration) {
	nb := p.Buckets
	if nb <= 0 {
		nb = DefaultBuckets
	}
	bd := p.Window / time.Duration(nb)
	if bd <= 0 {
		return 1, p.Window
	}
	return nb, bd
}

func normalize(policy Policy) Policy {
	if policy.Window <= 0 {
		policy.Window = 10 * time.Second
	}
	if policy.Buckets <= 0 {
		policy.Buckets = DefaultBuckets
	}
	if policy.MinRequests <= 0 {
		policy.MinRequests = 10
	}
	if math.IsNaN(policy.FailureRatio) || policy.FailureRatio <= 0 || policy.FailureRatio > 1 {
		policy.FailureRatio = 0.5
	}
	if policy.OpenTimeout <= 0 {
		policy.OpenTimeout = 5 * time.Second
	}
	if policy.HalfOpenMaxProbes <= 0 {
		policy.HalfOpenMaxProbes = 1
	}
	if policy.MaxKeys <= 0 {
		policy.MaxKeys = DefaultMaxKeys
	}
	if policy.IdleTTL <= 0 {
		policy.IdleTTL = DefaultIdleTTL
	}
	if policy.ShouldTrip == nil {
		policy.ShouldTrip = defaultShouldTrip
	}
	return policy
}

// UpdatePolicy hot-swaps thresholds in place, preserving tracked circuit state.
// Changing Scope discards tracked circuits because their keys are no longer comparable.
func (b *Breaker) UpdatePolicy(policy Policy) {
	policy = normalize(policy)
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if policy.Scope != b.policy.Scope {
		b.entries = make(map[string]*entry)
		b.idleLRU = list.New()
		b.activeLRU = list.New()
	}
	nb, bd := computeBuckets(policy)
	if nb != b.numBuckets || bd != b.bucketDur {
		b.epoch = now
		b.numBuckets = nb
		b.bucketDur = bd
		for _, e := range b.entries {
			e.buckets = make([]windowBucket, nb)
		}
	}
	b.policy = policy
	b.evictLocked(now, 0)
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
		errors.CodeOutOfRange,
		errors.CodeUnimplemented,
		errors.CodeAborted,
		errors.CodeUnauthenticated:
		return false
	default:
		return true
	}
}

func (b *Breaker) bucketIDLocked(now time.Time) int64 {
	delta := now.Sub(b.epoch)
	if delta <= 0 {
		return 0
	}
	return int64(delta / b.bucketDur)
}

// isProtectedLocked reports whether an entry must not be evicted because it is actively
// blocking traffic (StateOpen within cooldown) or running half-open probes.
func (b *Breaker) isProtectedLocked(e *entry, now time.Time) bool {
	if e.state == StateOpen && now.Sub(e.openedAt) < b.policy.OpenTimeout {
		return true
	}
	if e.state == StateHalfOpen && e.halfOpenInFlight > 0 {
		return true
	}
	return false
}

func (b *Breaker) syncProtectionLocked(e *entry, now time.Time) {
	if e.lruElem == nil || b.entries[e.key] != e {
		return
	}
	want := b.isProtectedLocked(e, now)
	if want == e.protected {
		return
	}
	if e.protected {
		b.activeLRU.Remove(e.lruElem)
		e.protected = false
		e.lruElem = b.idleLRU.PushFront(e)
	} else {
		b.idleLRU.Remove(e.lruElem)
		e.protected = true
		e.lruElem = b.activeLRU.PushFront(e)
	}
}

func (b *Breaker) deleteEntryLocked(e *entry) {
	if e.lruElem != nil {
		if e.protected {
			b.activeLRU.Remove(e.lruElem)
		} else {
			b.idleLRU.Remove(e.lruElem)
		}
		e.lruElem = nil
	}
	delete(b.entries, e.key)
}

func (b *Breaker) evictLocked(now time.Time, reserve int) {
	maxAllowed := max(0, b.policy.MaxKeys-reserve)
	hardAllowed := max(0, hardKeyCap(b.policy.MaxKeys)-reserve)
	// 1. Evict idle entries past IdleTTL in O(evicted) time.
	for el := b.idleLRU.Back(); el != nil; {
		prev := el.Prev()
		e := el.Value.(*entry)
		if now.Sub(e.lastAccess) < b.policy.IdleTTL {
			break // list is ordered by lastAccess; newer entries follow
		}
		b.deleteEntryLocked(e)
		el = prev
	}
	// 2. Demote or evict cooled-down/non-probing entries from activeLRU past IdleTTL.
	for el := b.activeLRU.Back(); el != nil; {
		prev := el.Prev()
		e := el.Value.(*entry)
		if now.Sub(e.lastAccess) < b.policy.IdleTTL {
			break
		}
		if !b.isProtectedLocked(e, now) {
			b.deleteEntryLocked(e)
		}
		el = prev
	}
	// 3. Enforce MaxKeys by evicting least-recently-used idle entries first.
	for len(b.entries) > maxAllowed && b.idleLRU.Len() > 0 {
		e := b.idleLRU.Back().Value.(*entry)
		b.deleteEntryLocked(e)
	}
	// 4. If still over MaxKeys, reclaim any activeLRU entries whose protection expired.
	if len(b.entries) > maxAllowed {
		for el := b.activeLRU.Back(); el != nil && len(b.entries) > maxAllowed; {
			prev := el.Prev()
			e := el.Value.(*entry)
			if !b.isProtectedLocked(e, now) {
				b.deleteEntryLocked(e)
			}
			el = prev
		}
	}
	// 5. Enforce hard upper bound (2 * MaxKeys) even if all tracked keys are active/open.
	for len(b.entries) > hardAllowed && b.activeLRU.Len() > 0 {
		e := b.activeLRU.Back().Value.(*entry)
		b.deleteEntryLocked(e)
	}
}

func (b *Breaker) touchLocked(e *entry, now time.Time) {
	e.lastAccess = now
	if e.lruElem != nil {
		if e.protected {
			b.activeLRU.MoveToFront(e.lruElem)
		} else {
			b.idleLRU.MoveToFront(e.lruElem)
		}
	}
}

func (b *Breaker) getOrCreateLocked(key string, now time.Time) *entry {
	if e, ok := b.entries[key]; ok {
		b.touchLocked(e, now)
		b.syncProtectionLocked(e, now)
		return e
	}
	b.evictLocked(now, 1)
	e := &entry{
		key:        key,
		state:      StateClosed,
		buckets:    make([]windowBucket, b.numBuckets),
		lastAccess: now,
	}
	e.lruElem = b.idleLRU.PushFront(e)
	b.entries[key] = e
	return e
}

// StateOf returns the current State for key (taking Open -> HalfOpen cooldown expiry into account).
func (b *Breaker) StateOf(key string) State {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	e, ok := b.entries[key]
	if !ok {
		return StateClosed
	}
	if e.state == StateOpen && now.Sub(e.openedAt) >= b.policy.OpenTimeout {
		return StateHalfOpen
	}
	return e.state
}

// permit is the admission ticket issued by acquire. It pins the circuit generation
// observed at admission time so a stale completion cannot corrupt a newer state.
type permit struct {
	b     *Breaker
	key   string
	gen   uint64
	probe bool
	once  sync.Once
}

func (p *permit) finish(out outcome) {
	p.once.Do(func() { p.b.complete(p, out) })
}

// Acquire checks whether a call for key may proceed. On success the returned record
// function MUST be invoked exactly once with the call outcome; it is generation-aware,
// so outcomes of calls admitted under a previous circuit state are ignored.
func (b *Breaker) Acquire(key string) (record func(error), err error) {
	p, err := b.acquire(key)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	shouldTrip := b.policy.ShouldTrip
	b.mu.Unlock()
	return func(callErr error) {
		p.finish(classify(nil, shouldTrip, callErr))
	}, nil
}

// Allow checks whether a call for key may proceed and must be paired with Record.
// Prefer Acquire (or Interceptor): Allow cannot correlate the later outcome with the
// circuit generation that admitted the call.
func (b *Breaker) Allow(key string) error {
	_, err := b.acquire(key)
	return err
}

func (b *Breaker) acquire(key string) (*permit, error) {
	if key == "" {
		key = "default"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()

	e := b.getOrCreateLocked(key, now)
	switch e.state {
	case StateOpen:
		elapsed := now.Sub(e.openedAt)
		if elapsed < b.policy.OpenTimeout {
			rem := b.policy.OpenTimeout - elapsed
			return nil, errors.Newf(errors.CodeUnavailable, "circuit breaker open for %s", key).
				WithDomain(errors.DomainFramework).
				WithRetryable(true).
				WithRetryAfter(rem).
				WithRemediation("Wait for circuit breaker cooldown or route traffic to another endpoint.")
		}
		e.transitionLocked(StateHalfOpen, now)
		e.halfOpenInFlight = 1
		b.syncProtectionLocked(e, now)
		return &permit{b: b, key: key, gen: e.gen, probe: true}, nil
	case StateHalfOpen:
		if e.halfOpenInFlight >= b.policy.HalfOpenMaxProbes {
			return nil, errors.Newf(errors.CodeUnavailable, "circuit breaker half-open probes saturated for %s", key).
				WithDomain(errors.DomainFramework).
				WithRetryable(true).
				WithRetryAfter(100 * time.Millisecond)
		}
		e.halfOpenInFlight++
		b.syncProtectionLocked(e, now)
		return &permit{b: b, key: key, gen: e.gen, probe: true}, nil
	default: // StateClosed
		return &permit{b: b, key: key, gen: e.gen}, nil
	}
}

func (b *Breaker) complete(p *permit, out outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	e, ok := b.entries[p.key]
	if !ok || e.gen != p.gen {
		// Stale: the circuit transitioned (or was reset) after this call was admitted.
		return
	}
	b.touchLocked(e, now)
	b.applyLocked(e, now, out)
}

// Record updates breaker metrics/transitions for key with call outcome err against
// the CURRENT circuit state (no generation check). Prefer the record function returned
// by Acquire, which ignores stale outcomes.
func (b *Breaker) Record(key string, err error) {
	if key == "" {
		key = "default"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	out := classify(nil, b.policy.ShouldTrip, err)
	b.applyLocked(b.getOrCreateLocked(key, now), now, out)
}

func (b *Breaker) applyLocked(e *entry, now time.Time, out outcome) {
	switch e.state {
	case StateClosed:
		if out == outcomeNeutral {
			return
		}
		bid := b.bucketIDLocked(now)
		e.addSampleLocked(bid, b.numBuckets, out == outcomeFailure)
		reqs, errs := e.windowTotalsLocked(bid)
		if reqs >= b.policy.MinRequests && float64(errs)/float64(reqs) >= b.policy.FailureRatio {
			e.transitionLocked(StateOpen, now)
			b.syncProtectionLocked(e, now)
		}
	case StateHalfOpen:
		if e.halfOpenInFlight > 0 {
			e.halfOpenInFlight--
		}
		switch out {
		case outcomeNeutral:
			b.syncProtectionLocked(e, now)
			return
		case outcomeFailure:
			e.transitionLocked(StateOpen, now)
			b.syncProtectionLocked(e, now)
			return
		}
		e.halfOpenSuccess++
		if e.halfOpenSuccess >= b.policy.HalfOpenMaxProbes {
			e.transitionLocked(StateClosed, now)
		}
		b.syncProtectionLocked(e, now)
	}
}

func isCanceled(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && stderrors.Is(ctx.Err(), context.Canceled) {
		return true
	}
	return stderrors.Is(err, context.Canceled) || errors.CodeOf(err) == errors.CodeCanceled
}

// classify maps a completed call to an outcome. Cancellation initiated by the caller's
// own context or CodeCanceled is neutral: it carries no signal about backend health.
func classify(ctx context.Context, shouldTrip func(error) bool, err error) outcome {
	if isCanceled(ctx, err) {
		return outcomeNeutral
	}
	if shouldTrip(err) {
		return outcomeFailure
	}
	return outcomeSuccess
}

// guard runs call under an admitted permit. The outcome is recorded via defer so a
// panicking handler still releases its half-open probe slot (recorded as a failure);
// the panic itself is not recovered and keeps propagating to outer interceptors.
func (b *Breaker) guard(ctx context.Context, key string, call func() error) error {
	p, err := b.acquire(key)
	if err != nil {
		return err
	}
	b.mu.Lock()
	shouldTrip := b.policy.ShouldTrip
	b.mu.Unlock()

	completed := false
	defer func() {
		if !completed {
			p.finish(outcomeFailure) // panic or runtime.Goexit inside the handler
		}
	}()
	callErr := call()
	completed = true
	p.finish(classify(ctx, shouldTrip, callErr))
	return callErr
}

// Interceptor returns a pipeline.Interceptor enforcing this Breaker on Unary and Stream calls.
// The interceptor reads the Breaker's live policy, so UpdatePolicy applies in place.
func (b *Breaker) Interceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var resp *message.Envelope
				err := b.guard(ctx, b.keyFrom(ctx, req), func() error {
					var callErr error
					resp, callErr = next(ctx, req)
					return callErr
				})
				return resp, err
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				return b.guard(ctx, b.keyFrom(ctx, nil), func() error {
					return next(ctx, s)
				})
			}
		},
	}
}

func (b *Breaker) keyFrom(ctx context.Context, req *message.Envelope) string {
	b.mu.Lock()
	scope := b.policy.Scope
	b.mu.Unlock()
	ci, ok := pipeline.CallInfoFromContext(ctx)
	if scope == ScopeEndpoint && ok && ci.Endpoint != nil && ci.Endpoint.Address != "" {
		return ci.Endpoint.Address
	}
	if ok && ci.Operation == nil {
		return "_unmatched"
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
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.evictLocked(now, 0)
	bid := b.bucketIDLocked(now)
	out := make(map[string]CircuitSnapshot, len(b.entries))
	for k, e := range b.entries {
		st := e.state
		if st == StateOpen && now.Sub(e.openedAt) >= b.policy.OpenTimeout {
			st = StateHalfOpen
		}
		reqs, errs := e.windowTotalsLocked(bid)
		out[k] = CircuitSnapshot{
			State:    st.String(),
			Requests: reqs,
			Failures: errs,
		}
	}
	return map[string]any{
		"window":       b.policy.Window.String(),
		"buckets":      b.numBuckets,
		"open_timeout": b.policy.OpenTimeout.String(),
		"tracked_keys": len(b.entries),
		"circuits":     maps.Clone(out),
	}
}

var breakerConfigSchema = []byte(`{
  "type": "object",
  "properties": {
    "window": {"type": "string", "x-mutability": "dynamic", "description": "Rolling statistical window duration (e.g. \"10s\")."},
    "buckets": {"type": "integer", "default": 10, "x-mutability": "dynamic", "description": "Number of sub-buckets spanning the rolling window."},
    "min_requests": {"type": "integer", "x-mutability": "dynamic", "description": "Minimum request volume before evaluating failure_ratio."},
    "failure_ratio": {"type": "number", "x-mutability": "dynamic", "description": "Failure ratio threshold in [0, 1] tripping the circuit."},
    "open_timeout": {"type": "string", "x-mutability": "dynamic", "description": "Cooldown duration in Open state before probing Half-Open (e.g. \"5s\")."},
    "half_open_max_probes": {"type": "integer", "x-mutability": "dynamic", "description": "Maximum concurrent probe requests allowed in Half-Open state."},
    "max_keys": {"type": "integer", "default": 10000, "x-mutability": "dynamic", "description": "Maximum tracked circuit keys before LRU eviction."},
    "idle_ttl": {"type": "string", "default": "10m0s", "x-mutability": "dynamic", "description": "Idle TTL after which inactive non-open circuit keys are evicted."},
    "scope": {"type": "string", "default": "logical", "x-mutability": "dynamic", "description": "Circuit tracking scope (\"logical\" or \"endpoint\")."}
  }
}`)

// Descriptor returns the static plugin.Descriptor registering the standard breaker filter factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindInterceptor, Name: "breaker"},
		Version:      "0.1.0",
		Description:  "Standard zero-dep rolling-window circuit breaker filter",
		ConfigPrefix: "interceptor.breaker",
		ConfigSchema: append([]byte(nil), breakerConfigSchema...),
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			p, err := policyFromDecoder(Policy{}, cfg)
			if err != nil {
				return nil, err
			}
			return &filterPlugin{
				defaultPolicy:  p,
				defaultBreaker: New(p),
			}, nil
		},
	}
}

type filterPlugin struct {
	mu             sync.RWMutex
	defaultPolicy  Policy
	defaultBreaker *Breaker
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

// Filters implements plugin.FilterProvider at PriorityBreaker.
// Endpoint-scoped breakers attach to StageClientAttempt; logical breakers attach to StageClientLogical.
func (fp *filterPlugin) Filters() []pipeline.FilterSpec {
	stage := pipeline.StageClientLogical
	if fp.basePolicy().Scope == ScopeEndpoint {
		stage = pipeline.StageClientAttempt
	}
	return []pipeline.FilterSpec{
		{
			Name:        "breaker",
			Plugin:      "interceptor/breaker",
			Priority:    pipeline.PriorityBreaker,
			Stages:      []pipeline.Stage{stage},
			Interceptor: fp.defaultBreaker.Interceptor(),
		},
	}
}

// Reload implements plugin.Reloader, updating plugin defaults and the default FilterProvider breaker.
func (fp *filterPlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(Policy{}, cfg)
	if err != nil {
		return err
	}
	fp.mu.Lock()
	fp.defaultPolicy = p
	def := fp.defaultBreaker
	fp.mu.Unlock()
	if def != nil {
		def.UpdatePolicy(p)
	}
	return nil
}

// NewFilter creates a Breaker-backed filter. Per-rule cfg keys overlay the plugin-level defaults.
func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p, err := policyFromDecoder(fp.basePolicy(), cfg)
	if err != nil {
		return nil, err
	}
	br := New(p)
	f := &filter{owner: fp, br: br, ic: br.Interceptor()}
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
		return fp.instances[0].br.Inspect()
	}
	out := make([]any, len(fp.instances))
	for i, f := range fp.instances {
		out[i] = f.br.Inspect()
	}
	return out
}

// filter is the managed Interceptor handed to *app.App. It implements plugin.Reloader
// so config changes reconfigure the existing Breaker in place (no new instance per
// reload), plugin.Inspector for /introspect, and plugin.Stopper so retired filters are
// dropped from the owning plugin's instance list.
type filter struct {
	owner *filterPlugin
	br    *Breaker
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
	f.br.UpdatePolicy(p)
	return nil
}

func (f *filter) Inspect() any { return f.br.Inspect() }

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
	if d, ok, err := cfgval.Duration(cfg, "window"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("window", "must not be negative")
		}
		p.Window = d
	}
	if d, ok, err := cfgval.Duration(cfg, "open_timeout"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("open_timeout", "must not be negative")
		}
		p.OpenTimeout = d
	}
	if n, ok, err := cfgval.Int(cfg, "min_requests"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("min_requests", "must not be negative")
		}
		p.MinRequests = n
	}
	if n, ok, err := cfgval.Int(cfg, "half_open_max_probes"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("half_open_max_probes", "must not be negative")
		}
		p.HalfOpenMaxProbes = n
	}
	if f, ok, err := cfgval.Float(cfg, "failure_ratio"); err != nil {
		return Policy{}, err
	} else if ok {
		if f < 0 || f > 1 {
			return Policy{}, cfgval.Invalid("failure_ratio", "must be within [0, 1] (0 selects the default)")
		}
		p.FailureRatio = f
	}
	if n, ok, err := cfgval.Int(cfg, "buckets"); err != nil {
		return Policy{}, err
	} else if ok {
		if n < 0 {
			return Policy{}, cfgval.Invalid("buckets", "must not be negative")
		}
		p.Buckets = n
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
	if raw, ok := cfg.Get("scope"); ok && raw != nil {
		switch cfg.String("scope", "") {
		case "", "logical":
			p.Scope = ScopeLogical
		case "endpoint":
			p.Scope = ScopeEndpoint
		default:
			return Policy{}, cfgval.Invalid("scope", `expected "logical" or "endpoint"`)
		}
	}
	return p, nil
}
