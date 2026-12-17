// Package hedging implements idempotency-guarded speculative request hedging
// for Client Logical Call pipelines.
package hedging

import (
	"context"
	"encoding/json"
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

// Policy configures speculative hedging attempts and trigger stagger delay.
type Policy struct {
	MaxAttempts        int           // Total concurrent/staggered attempts allowed (>= 1).
	Delay              time.Duration // Wait time before launching the next hedged attempt.
	AllowNonIdempotent bool
}

var hedgingConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"max_attempts": {
			"type": "integer",
			"minimum": 1,
			"x-mutability": "dynamic",
			"description": "Maximum concurrent/staggered hedged attempts including the primary request."
		},
		"delay": {
			"type": "string",
			"x-mutability": "dynamic",
			"description": "Stagger delay before launching the next speculative hedged attempt (e.g. \"50ms\")."
		},
		"allow_non_idempotent": {
			"type": "boolean",
			"default": false,
			"x-mutability": "dynamic",
			"description": "Whether hedging is permitted on operations not marked idempotent."
		}
	}
}`)

type outcome struct {
	resp *message.Envelope
	err  error
}

func normalizePolicy(policy Policy) Policy {
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 2
	}
	if policy.Delay <= 0 {
		policy.Delay = 100 * time.Millisecond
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
	if (!idempotent && !policy.AllowNonIdempotent) || policy.MaxAttempts == 1 {
		return next(ctx, req)
	}

	hedgeCtx, cancelHedge := context.WithCancel(ctx)
	defer cancelHedge()

	ch := make(chan outcome, policy.MaxAttempts)
	launch := func() {
		attemptReq := req
		if req != nil {
			attemptReq = req.Clone()
		}
		go func() {
			var (
				resp *message.Envelope
				err  error
			)
			defer func() {
				if r := recover(); r != nil {
					resp = nil
					err = errors.Newf(errors.CodeInternal, "panic in hedged attempt: %v", r).
						WithDomain(errors.DomainFramework)
				}
				ch <- outcome{resp: resp, err: err}
			}()
			resp, err = next(hedgeCtx, attemptReq)
		}()
	}

	var (
		timer       *time.Timer
		timerActive bool
	)
	stopTimer := func() {
		if timer != nil && timerActive {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerActive = false
		}
	}
	defer stopTimer()

	launched := 1
	completed := 0
	var lastErr error
	launch()

	for completed < policy.MaxAttempts {
		var timerCh <-chan time.Time
		if launched < policy.MaxAttempts {
			if timer == nil {
				timer = time.NewTimer(policy.Delay)
				timerActive = true
			} else if !timerActive {
				timer.Reset(policy.Delay)
				timerActive = true
			}
			timerCh = timer.C
		} else {
			stopTimer()
		}
		select {
		case res := <-ch:
			completed++
			if res.err == nil {
				cancelHedge()
				return res.resp, nil
			}
			lastErr = res.err
			if !errors.IsRetryable(res.err) {
				cancelHedge()
				return nil, res.err
			}
			// If an in-flight retryable attempt failed early and another isn't started yet, trigger immediately.
			if launched == completed && launched < policy.MaxAttempts {
				stopTimer()
				launched++
				launch()
			}
		case <-timerCh:
			timerActive = false
			launched++
			launch()
		case <-ctx.Done():
			cancelHedge()
			return nil, errors.From(ctx.Err())
		}
	}
	return nil, lastErr
}

// Descriptor returns the static plugin.Descriptor registering the standard hedging filter provider and factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindFilter, Name: "hedging"},
		Version:      "0.1.0",
		Description:  "Idempotency-guarded speculative request hedging filter for client logical pipelines",
		ConfigSchema: hedgingConfigSchema,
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
			Name:     "hedging",
			Plugin:   "interceptor/hedging",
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
		"delay":                p.Delay.String(),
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
		"delay":                p.Delay.String(),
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
	if d, ok, err := cfgval.Duration(cfg, "delay"); err != nil {
		return Policy{}, err
	} else if ok {
		if d < 0 {
			return Policy{}, cfgval.Invalid("delay", "must not be negative")
		}
		p.Delay = d
	}
	if raw, present := cfg.Get("allow_non_idempotent"); present && raw != nil {
		switch v := raw.(type) {
		case bool:
			p.AllowNonIdempotent = v
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "true":
				p.AllowNonIdempotent = true
			case "false":
				p.AllowNonIdempotent = false
			default:
				return Policy{}, cfgval.Invalid("allow_non_idempotent", "expected a boolean")
			}
		default:
			return Policy{}, cfgval.Invalid("allow_non_idempotent", "expected a boolean")
		}
	}
	return p, nil
}
