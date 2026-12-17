// Package timeout implements cascading deadline propagation (Client side)
// and inbound deadline clamping (Server side) interceptors.
package timeout

import (
	"context"
	stderrors "errors"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

// Policy configures default and maximum timeout budgets for declarative timeout filters.
type Policy struct {
	DefaultTimeout time.Duration
	MaxTimeout     time.Duration
}

var timeoutConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"default_timeout": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Default timeout applied when no tighter deadline is present (e.g. \"5s\", \"200ms\", or \"0\" to disable)."
		},
		"max_timeout": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Maximum allowed server timeout clamping larger inbound propagated budgets (e.g. \"30s\", or \"0\" for uncapped)."
		}
	}
}`)

// ClientInterceptor propagates context deadlines into Envelope.Meta / Stream.Meta
// and clamps missing or looser parent deadlines down to defaultTimeout.
func ClientInterceptor(defaultTimeout time.Duration) pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				return runClientUnary(ctx, req, defaultTimeout, next)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				return runClientStream(ctx, s, defaultTimeout, next)
			}
		},
	}
}

func runClientUnary(ctx context.Context, req *message.Envelope, defaultTimeout time.Duration, next pipeline.Handler) (*message.Envelope, error) {
	var cancel context.CancelFunc
	dl, ok := ctx.Deadline()
	if defaultTimeout > 0 && (!ok || time.Until(dl) > defaultTimeout) {
		ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
		defer cancel()
		dl, ok = ctx.Deadline()
	}
	if ok {
		rem := time.Until(dl)
		if rem <= 0 {
			return nil, errors.New(errors.CodeDeadlineExceeded, "request deadline already exceeded before send").
				WithDomain(errors.DomainFramework)
		}
		ms := rem.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		if req == nil {
			req = &message.Envelope{}
		}
		req.Meta = message.EnsureMetadata(req.Meta)
		req.Meta.Set(message.MetaDeadline, strconv.FormatInt(ms, 10))
	}
	resp, err := next(ctx, req)
	return resp, normalizeContextErr(err)
}

func runClientStream(ctx context.Context, s pipeline.Stream, defaultTimeout time.Duration, next pipeline.StreamHandler) error {
	var cancel context.CancelFunc
	dl, ok := ctx.Deadline()
	if defaultTimeout > 0 && (!ok || time.Until(dl) > defaultTimeout) {
		ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
		defer cancel()
		dl, ok = ctx.Deadline()
	}
	if ok {
		rem := time.Until(dl)
		if rem <= 0 {
			return errors.New(errors.CodeDeadlineExceeded, "request deadline already exceeded before send").
				WithDomain(errors.DomainFramework)
		}
		ms := rem.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		s = attachStreamDeadline(pipeline.WithStreamContext(s, ctx), strconv.FormatInt(ms, 10))
	} else if s != nil {
		s = pipeline.WithStreamContext(s, ctx)
	}
	return normalizeContextErr(next(ctx, s))
}

// ServerInterceptor parses propagated deadlines from Envelope.Meta / Stream.Meta and clamps them to [0, maxTimeout].
func ServerInterceptor(defaultTimeout, maxTimeout time.Duration) pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				return runServerUnary(ctx, req, defaultTimeout, maxTimeout, next)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				return runServerStream(ctx, s, defaultTimeout, maxTimeout, next)
			}
		},
	}
}

func runServerUnary(ctx context.Context, req *message.Envelope, defaultTimeout, maxTimeout time.Duration, next pipeline.Handler) (*message.Envelope, error) {
	var raw string
	if req != nil {
		raw = req.Meta.Get(message.MetaDeadline)
	}
	applied, err := parsePropagatedDeadline(raw, defaultTimeout)
	if err != nil {
		return nil, err
	}
	if maxTimeout > 0 && (applied <= 0 || applied > maxTimeout) {
		applied = maxTimeout
	}
	if applied > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, applied)
		defer cancel()
	}
	resp, callErr := next(ctx, req)
	return resp, normalizeContextErr(callErr)
}

func runServerStream(ctx context.Context, s pipeline.Stream, defaultTimeout, maxTimeout time.Duration, next pipeline.StreamHandler) error {
	var raw string
	if s != nil {
		raw = s.Meta().Get(message.MetaDeadline)
	}
	if raw == "" {
		if head, ok := transport.StreamHeadFromContext(ctx); ok {
			raw = head.Headers.Get(message.MetaDeadline)
		}
	}
	applied, err := parsePropagatedDeadline(raw, defaultTimeout)
	if err != nil {
		return err
	}
	if maxTimeout > 0 && (applied <= 0 || applied > maxTimeout) {
		applied = maxTimeout
	}
	if applied > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, applied)
		defer cancel()
	}
	if s != nil {
		s = pipeline.WithStreamContext(s, ctx)
	}
	return normalizeContextErr(next(ctx, s))
}

// Descriptor returns the static plugin.Descriptor registering the timeout filter provider and factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindFilter, Name: "timeout"},
		Version:      "0.1.0",
		Description:  "Cascading client deadline propagation and server inbound deadline clamping filter",
		ConfigSchema: timeoutConfigSchema,
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			p, err := policyFromDecoder(Policy{}, cfg)
			if err != nil {
				return nil, err
			}
			fp := &filterPlugin{}
			fp.policy.Store(&p)
			return fp, nil
		},
	}
}

type filterPlugin struct {
	policy    atomic.Pointer[Policy]
	mu        sync.RWMutex
	instances []*filter
}

var (
	_ plugin.FilterProvider = (*filterPlugin)(nil)
	_ plugin.FilterFactory  = (*filterPlugin)(nil)
	_ plugin.Reloader       = (*filterPlugin)(nil)
	_ plugin.Inspector      = (*filterPlugin)(nil)
)

func (fp *filterPlugin) currentPolicy() Policy {
	if p := fp.policy.Load(); p != nil {
		return *p
	}
	return Policy{}
}

func (fp *filterPlugin) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "timeout",
			Plugin:      "interceptor/timeout",
			Priority:    pipeline.PriorityTimeout,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Interceptor: fp.liveServerInterceptor(),
		},
		{
			Name:        "timeout",
			Plugin:      "interceptor/timeout",
			Priority:    pipeline.PriorityTimeout,
			Stages:      []pipeline.Stage{pipeline.StageClientLogical},
			Interceptor: fp.liveClientInterceptor(),
		},
	}
}

func (fp *filterPlugin) liveServerInterceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				p := fp.currentPolicy()
				return runServerUnary(ctx, req, p.DefaultTimeout, p.MaxTimeout, next)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				p := fp.currentPolicy()
				return runServerStream(ctx, s, p.DefaultTimeout, p.MaxTimeout, next)
			}
		},
	}
}

func (fp *filterPlugin) liveClientInterceptor() pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				p := fp.currentPolicy()
				return runClientUnary(ctx, req, p.DefaultTimeout, next)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				p := fp.currentPolicy()
				return runClientStream(ctx, s, p.DefaultTimeout, next)
			}
		},
	}
}

func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	p, err := policyFromDecoder(fp.currentPolicy(), cfg)
	if err != nil {
		return nil, err
	}
	f := &filter{owner: fp}
	f.policy.Store(&p)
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
	fp.policy.Store(&p)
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
	p := fp.currentPolicy()
	fp.mu.RLock()
	n := len(fp.instances)
	fp.mu.RUnlock()
	return map[string]any{
		"default_timeout": p.DefaultTimeout.String(),
		"max_timeout":     p.MaxTimeout.String(),
		"filter_rules":    n,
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
	return Policy{}
}

func isClientStage(ctx context.Context, p Policy, hasInboundDeadline bool) bool {
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok && ci.Stage != "" {
		switch ci.Stage {
		case pipeline.StageClientLogical, pipeline.StageClientAttempt, pipeline.StagePeerOutbound:
			return true
		default:
			return false
		}
	}
	if p.MaxTimeout > 0 || hasInboundDeadline {
		return false
	}
	return true
}

func (f *filter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		p := f.currentPolicy()
		hasIn := req != nil && req.Meta.Get(message.MetaDeadline) != ""
		if isClientStage(ctx, p, hasIn) {
			return runClientUnary(ctx, req, p.DefaultTimeout, next)
		}
		return runServerUnary(ctx, req, p.DefaultTimeout, p.MaxTimeout, next)
	}
}

func (f *filter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		p := f.currentPolicy()
		hasIn := s != nil && s.Meta().Get(message.MetaDeadline) != ""
		if !hasIn {
			if head, ok := transport.StreamHeadFromContext(ctx); ok {
				hasIn = head.Headers.Get(message.MetaDeadline) != ""
			}
		}
		if isClientStage(ctx, p, hasIn) {
			return runClientStream(ctx, s, p.DefaultTimeout, next)
		}
		return runServerStream(ctx, s, p.DefaultTimeout, p.MaxTimeout, next)
	}
}

func (f *filter) Reload(_ context.Context, cfg config.Decoder) error {
	p, err := policyFromDecoder(f.owner.currentPolicy(), cfg)
	if err != nil {
		return err
	}
	f.policy.Store(&p)
	return nil
}

func (f *filter) Inspect() any {
	p := f.currentPolicy()
	return map[string]any{
		"default_timeout": p.DefaultTimeout.String(),
		"max_timeout":     p.MaxTimeout.String(),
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
	if d, ok, err := cfgval.Duration(cfg, "default_timeout"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("default_timeout", "must not be negative")
		}
		p.DefaultTimeout = d
	}
	if d, ok, err := cfgval.Duration(cfg, "max_timeout"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("max_timeout", "must not be negative")
		}
		p.MaxTimeout = d
	}
	return p, nil
}

// maxMillis is the largest millisecond count representable as a time.Duration.
const maxMillis = int64(math.MaxInt64 / int64(time.Millisecond))

// parsePropagatedDeadline validates and converts a propagated millisecond budget.
// Non-integer or negative values fail with CodeInvalidArgument; 0 fails with
// CodeDeadlineExceeded; values beyond time.Duration range clamp to maxMillis.
func parsePropagatedDeadline(raw string, defaultTimeout time.Duration) (time.Duration, error) {
	if raw == "" {
		return defaultTimeout, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, errors.Newf(errors.CodeInvalidArgument, "invalid propagated deadline %q", raw).
			WithDomain(errors.DomainFramework)
	}
	if ms < 0 {
		return 0, errors.Newf(errors.CodeInvalidArgument, "invalid negative propagated deadline %q", raw).
			WithDomain(errors.DomainFramework)
	}
	if ms == 0 {
		return 0, errors.New(errors.CodeDeadlineExceeded, "propagated deadline expired").
			WithDomain(errors.DomainFramework)
	}
	if ms > maxMillis {
		ms = maxMillis
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func normalizeContextErr(err error) error {
	if err == nil {
		return nil
	}
	if stderrors.Is(err, context.DeadlineExceeded) || stderrors.Is(err, context.Canceled) {
		return errors.From(err)
	}
	return err
}

func attachStreamDeadline(s pipeline.Stream, msStr string) pipeline.Stream {
	if s == nil {
		return nil
	}
	if m := s.Meta(); m != nil {
		m.Set(message.MetaDeadline, msStr)
		return s
	}
	return &deadlineMetaStream{
		Stream: s,
		meta:   message.Metadata{message.MetaDeadline: {msStr}},
	}
}

type deadlineMetaStream struct {
	pipeline.Stream
	meta message.Metadata
}

func (d *deadlineMetaStream) Meta() message.Metadata { return d.meta }
func (d *deadlineMetaStream) Unwrap() pipeline.Stream { return d.Stream }

func (d *deadlineMetaStream) Close() error {
	if cl, ok := d.Stream.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}
