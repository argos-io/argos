// Package pipeline: configurable Filter orchestration, CallInfo context, Matchers,
// atomic hot-reloadable FilterChain, and simplified HookFilter adapters.
package pipeline

import (
	"context"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
)

// Stage identifies an execution point where Filters run.
type Stage string

const (
	StageServer        Stage = "server"
	StageClientLogical Stage = "client.logical"
	StageClientAttempt Stage = "client.attempt"
	StagePeerInbound   Stage = "peer.inbound"
	StagePeerOutbound  Stage = "peer.outbound"
)

// MessagePattern converts a contract.Pattern string constant to message.Pattern.
func MessagePattern(p contract.Pattern) message.Pattern {
	switch p {
	case contract.PatternUnary:
		return message.PatternUnary
	case contract.PatternOneWay:
		return message.PatternOneWay
	case contract.PatternServerStream:
		return message.PatternServerStream
	case contract.PatternClientStream:
		return message.PatternClientStream
	case contract.PatternBidiStream:
		return message.PatternBidiStream
	default:
		return 0
	}
}

// Standard Priority bands (smaller runs outermost; strictly decoupled from plugin initialization DAG).
const (
	PriorityRecovery  = 100
	PriorityTelemetry = 200
	PriorityTimeout   = 300
	PriorityAuthN     = 400
	PriorityAuthZ     = 450
	PriorityRateLimit = 500
	PriorityBreaker   = 520
	PriorityRetry     = 550
	PriorityValidate  = 600
	PriorityBusiness  = 700
	PriorityRedact    = 800
)

// CallInfo exposes unified protocol, contract IR, session, and endpoint context to Filters.
type CallInfo struct {
	Stage     Stage
	Protocol  string
	Service   string
	Method    string
	Pattern   message.Pattern
	Operation *contract.Operation
	Session   message.SessionView
	PeerAddr  string
	LocalAddr string
	Endpoint  *naming.Endpoint
	Attempt   int
}

// FullMethod returns the canonical "Service/Method" name without leading slash.
func (c CallInfo) FullMethod() string {
	svc := strings.Trim(strings.TrimSpace(c.Service), "/")
	meth := strings.Trim(strings.TrimSpace(c.Method), "/")
	switch {
	case svc == "" && meth == "":
		return ""
	case svc == "":
		return meth
	case meth == "":
		return svc
	default:
		return svc + "/" + meth
	}
}

type callInfoContextKey struct{}

// WithCallInfo attaches info to ctx.
func WithCallInfo(ctx context.Context, info CallInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, callInfoContextKey{}, info)
}

// CallInfoFromContext extracts CallInfo attached by Server, Client, or Peer dispatchers.
func CallInfoFromContext(ctx context.Context) (CallInfo, bool) {
	if ctx == nil {
		return CallInfo{}, false
	}
	info, ok := ctx.Value(callInfoContextKey{}).(CallInfo)
	return info, ok
}

// Matcher restricts which operations a FilterSpec intercepts. Empty slices match everything.
type Matcher struct {
	Services       []string `json:"services,omitempty"`
	Methods        []string `json:"methods,omitempty"`
	ExcludeMethods []string `json:"exclude_methods,omitempty"`
	Protocols      []string `json:"protocols,omitempty"`
	Patterns       []string `json:"patterns,omitempty"`
	SideEffects    []string `json:"side_effects,omitempty"`
}

// Clone returns a deep copy of m.
func (m Matcher) Clone() Matcher {
	return Matcher{
		Services:       slices.Clone(m.Services),
		Methods:        slices.Clone(m.Methods),
		ExcludeMethods: slices.Clone(m.ExcludeMethods),
		Protocols:      slices.Clone(m.Protocols),
		Patterns:       slices.Clone(m.Patterns),
		SideEffects:    slices.Clone(m.SideEffects),
	}
}

// Matches evaluates whether info satisfies all non-empty constraints in m.
func (m Matcher) Matches(info CallInfo) bool {
	svc := strings.Trim(strings.TrimSpace(info.Service), "/")
	full := info.FullMethod()

	for _, ex := range m.ExcludeMethods {
		pat := strings.TrimPrefix(strings.TrimSpace(ex), "/")
		if pat != "" && globMatch(pat, full) {
			return false
		}
	}
	if len(m.Services) > 0 && !matchAnyGlob(m.Services, svc, false) {
		return false
	}
	if len(m.Methods) > 0 && !matchAnyGlob(m.Methods, full, true) {
		return false
	}
	if len(m.Protocols) > 0 && !matchAnyFold(m.Protocols, info.Protocol) {
		return false
	}
	if len(m.Patterns) > 0 {
		patStr := ""
		if info.Pattern != 0 {
			patStr = info.Pattern.String()
		} else if info.Operation != nil {
			patStr = string(info.Operation.Pattern)
		}
		if !matchAnyFold(m.Patterns, patStr) {
			return false
		}
	}
	if len(m.SideEffects) > 0 {
		se := ""
		if info.Operation != nil {
			se = string(info.Operation.SideEffect)
		}
		if !matchAnyFold(m.SideEffects, se) {
			return false
		}
	}
	return true
}

func matchAnyGlob(patterns []string, target string, trimLeadingSlash bool) bool {
	for _, pat := range patterns {
		p := strings.TrimSpace(pat)
		if trimLeadingSlash {
			p = strings.TrimPrefix(p, "/")
		}
		if p != "" && globMatch(p, target) {
			return true
		}
	}
	return false
}

func matchAnyFold(patterns []string, target string) bool {
	for _, pat := range patterns {
		p := strings.TrimSpace(pat)
		if p == "*" || (p != "" && strings.EqualFold(p, target)) {
			return true
		}
	}
	return false
}

// globMatch implements zero-allocation '*' and '?' glob matching.
func globMatch(pattern, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

// FilterSpec binds a named Interceptor to execution Stages, Priority, and Matcher rules.
type FilterSpec struct {
	Name        string      `json:"name"`
	Plugin      string      `json:"plugin,omitempty"`
	Priority    int         `json:"priority,omitempty"`
	Stages      []Stage     `json:"stages,omitempty"`
	Match       Matcher     `json:"match,omitempty"`
	Enabled     *bool       `json:"enabled,omitempty"`
	Interceptor Interceptor `json:"-"`
}

// IsEnabled reports whether the filter is enabled (defaults to true when Enabled == nil).
func (f FilterSpec) IsEnabled() bool {
	if f.Enabled != nil {
		return *f.Enabled
	}
	return true
}

// MatchesStage reports whether f applies to stage (empty Stages matches all stages).
func (f FilterSpec) MatchesStage(stage Stage) bool {
	if len(f.Stages) == 0 || stage == "" {
		return true
	}
	for _, st := range f.Stages {
		if st == stage {
			return true
		}
	}
	return false
}

// Clone returns a defensive copy of f.
func (f FilterSpec) Clone() FilterSpec {
	cp := f
	cp.Stages = slices.Clone(f.Stages)
	cp.Match = f.Match.Clone()
	if f.Enabled != nil {
		b := *f.Enabled
		cp.Enabled = &b
	}
	return cp
}

// SortFilterSpecs stably sorts specs by Priority ascending, then Name ascending.
func SortFilterSpecs(specs []FilterSpec) {
	sort.SliceStable(specs, func(i, j int) bool {
		if specs[i].Priority != specs[j].Priority {
			return specs[i].Priority < specs[j].Priority
		}
		return specs[i].Name < specs[j].Name
	})
}

type filterCacheKey struct {
	stage      Stage
	protocol   string
	service    string
	method     string
	pattern    message.Pattern
	sideEffect contract.SideEffect
}

// maxFilterCacheEntries caps compiled per-operation interceptor lists cached
// per FilterChain snapshot; calls beyond the cap are matched uncached.
const maxFilterCacheEntries = 4096

type filterSnapshot struct {
	specs     []FilterSpec
	cache     sync.Map // map[filterCacheKey][]Interceptor
	cacheSize atomic.Int64
}

// FilterChain manages an atomic hot-reloadable snapshot of FilterSpecs with per-operation
// compiled interceptor list caching.
type FilterChain struct {
	snap atomic.Pointer[filterSnapshot]
}

// NewFilterChain creates a FilterChain initialized with specs.
func NewFilterChain(specs ...FilterSpec) *FilterChain {
	c := &FilterChain{}
	c.Replace(specs...)
	return c
}

// Replace atomically installs specs (preserving caller order) and invalidates cached matches.
func (c *FilterChain) Replace(specs ...FilterSpec) {
	if c == nil {
		return
	}
	active := make([]FilterSpec, 0, len(specs))
	for _, s := range specs {
		if !s.IsEnabled() || s.Interceptor == nil {
			continue
		}
		active = append(active, s.Clone())
	}
	c.snap.Store(&filterSnapshot{specs: active})
}

// Append appends specs to the existing chain and swaps atomically.
func (c *FilterChain) Append(specs ...FilterSpec) {
	if c == nil || len(specs) == 0 {
		return
	}
	cur := c.Specs()
	cur = append(cur, specs...)
	c.Replace(cur...)
}

// Specs returns a defensive copy of active FilterSpecs for runtime introspection.
func (c *FilterChain) Specs() []FilterSpec {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.specs) == 0 {
		return nil
	}
	out := make([]FilterSpec, len(snap.specs))
	for i, s := range snap.specs {
		out[i] = s.Clone()
	}
	return out
}

// Resolve returns a copy of the ordered slice of Interceptors matching info from the current snapshot cache.
func (c *FilterChain) Resolve(info CallInfo) []Interceptor {
	return slices.Clone(c.resolve(info))
}

func (c *FilterChain) resolve(info CallInfo) []Interceptor {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.specs) == 0 {
		return nil
	}
	var se contract.SideEffect
	if info.Operation != nil {
		se = info.Operation.SideEffect
	}
	pat := info.Pattern
	if pat == 0 && info.Operation != nil {
		pat = MessagePattern(info.Operation.Pattern)
	}
	key := filterCacheKey{
		stage:      info.Stage,
		protocol:   strings.ToLower(strings.TrimSpace(info.Protocol)),
		service:    strings.Trim(strings.TrimSpace(info.Service), "/"),
		method:     strings.Trim(strings.TrimSpace(info.Method), "/"),
		pattern:    pat,
		sideEffect: se,
	}
	if cached, ok := snap.cache.Load(key); ok {
		return cached.([]Interceptor)
	}
	var matched []Interceptor
	for _, spec := range snap.specs {
		if spec.MatchesStage(info.Stage) && spec.Match.Matches(info) {
			matched = append(matched, spec.Interceptor)
		}
	}
	// Only cache calls resolved against a contract Operation: unresolved calls
	// (e.g. Unimplemented with peer-supplied method names) would otherwise let
	// remote input grow the cache without bound. A hard cap guards the rest.
	if info.Operation != nil && snap.cacheSize.Load() < maxFilterCacheEntries {
		if _, loaded := snap.cache.LoadOrStore(key, matched); !loaded {
			snap.cacheSize.Add(1)
		}
	}
	return matched
}

// WrapUnary wraps h with all Interceptors in c matching info.
func (c *FilterChain) WrapUnary(info CallInfo, h Handler) Handler {
	if h == nil || c == nil {
		return h
	}
	ints := c.resolve(info)
	if len(ints) == 0 {
		return h
	}
	return ApplyUnary(h, ints...)
}

// WrapStream wraps h with all Interceptors in c matching info and syncs Stream.Context().
func (c *FilterChain) WrapStream(info CallInfo, h StreamHandler) StreamHandler {
	if h == nil {
		return nil
	}
	if c == nil {
		return wrapStreamContext(h)
	}
	ints := c.resolve(info)
	if len(ints) == 0 {
		return wrapStreamContext(h)
	}
	return ApplyStream(h, ints...)
}

// HookFilter lets callers write pre/post logic around Unary/OneWay calls and per-message
// streaming Send/Recv without implementing a full Stream wrapper.
// If Before returns a non-nil error, execution aborts immediately without invoking next or After.
type HookFilter struct {
	Before        func(ctx context.Context, req *message.Envelope) (context.Context, error)
	After         func(ctx context.Context, req, resp *message.Envelope, err error) (*message.Envelope, error)
	OnStreamStart func(ctx context.Context, s Stream) (context.Context, error)
	OnStreamEnd   func(ctx context.Context, s Stream, err error) error
	OnRecv        func(ctx context.Context, msg *message.Envelope, err error) (*message.Envelope, error)
	OnSend        func(ctx context.Context, msg *message.Envelope) (*message.Envelope, error)
}

func (h HookFilter) WrapUnary(next Handler) Handler {
	if h.Before == nil && h.After == nil {
		return next
	}
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if h.Before != nil {
			nextCtx, err := h.Before(ctx, req)
			if err != nil {
				return nil, err
			}
			if nextCtx != nil {
				ctx = nextCtx
			}
		}
		resp, err := next(ctx, req)
		if h.After != nil {
			return h.After(ctx, req, resp, err)
		}
		return resp, err
	}
}

func (h HookFilter) WrapStream(next StreamHandler) StreamHandler {
	if h.OnStreamStart == nil && h.OnStreamEnd == nil && h.OnRecv == nil && h.OnSend == nil {
		return next
	}
	return func(ctx context.Context, s Stream) error {
		if h.OnStreamStart != nil {
			nextCtx, err := h.OnStreamStart(ctx, s)
			if err != nil {
				return err
			}
			if nextCtx != nil {
				ctx = nextCtx
			}
		}
		wrapped := WithStreamContext(s, ctx)
		if h.OnRecv != nil || h.OnSend != nil {
			wrapped = &hookedStream{
				Stream: wrapped,
				onRecv: h.OnRecv,
				onSend: h.OnSend,
			}
		}
		err := next(ctx, wrapped)
		if h.OnStreamEnd != nil {
			return h.OnStreamEnd(ctx, wrapped, err)
		}
		return err
	}
}

type hookedStream struct {
	Stream
	onRecv func(ctx context.Context, msg *message.Envelope, err error) (*message.Envelope, error)
	onSend func(ctx context.Context, msg *message.Envelope) (*message.Envelope, error)
}

func (h *hookedStream) Unwrap() Stream { return h.Stream }

func (h *hookedStream) Close() error {
	if cl, ok := h.Stream.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

func (h *hookedStream) Recv() (*message.Envelope, error) {
	msg, err := h.Stream.Recv()
	if h.onRecv != nil {
		return h.onRecv(h.Stream.Context(), msg, err)
	}
	return msg, err
}

func (h *hookedStream) Send(msg *message.Envelope) error {
	if h.onSend != nil {
		nextMsg, err := h.onSend(h.Stream.Context(), msg)
		if err != nil {
			return err
		}
		msg = nextMsg
	}
	return h.Stream.Send(msg)
}
