// Package recovery provides a panic-recovery pipeline.Interceptor converting
// unexpected panics into canonical CodeInternal errors without crashing the process.
package recovery

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync/atomic"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/plugin/governance/internal/cfgval"
)

var recoveryConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"enabled": {
			"type": "boolean",
			"default": true,
			"x-mutability": "dynamic",
			"description": "Whether panic recovery is enabled."
		}
	}
}`)

// Interceptor recovers panics in Unary and Stream handlers.
type Interceptor struct {
	Logger     *slog.Logger
	resolveLog func() *slog.Logger
}

var (
	_ pipeline.Interceptor  = (*Interceptor)(nil)
	_ plugin.FilterProvider = (*Interceptor)(nil)
	_ plugin.FilterFactory  = (*Interceptor)(nil)
)

func New(logger *slog.Logger) *Interceptor {
	if logger == nil {
		logger = slog.Default()
	}
	return &Interceptor{Logger: logger}
}

func (r *Interceptor) logger() *slog.Logger {
	if r != nil {
		if r.resolveLog != nil {
			if lg := r.resolveLog(); lg != nil {
				return lg
			}
		}
		if r.Logger != nil {
			return r.Logger
		}
	}
	return slog.Default()
}

// Filters implements plugin.FilterProvider at PriorityRecovery on StageServer and StagePeerInbound.
func (r *Interceptor) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "recovery",
			Plugin:      "interceptor/recovery",
			Priority:    pipeline.PriorityRecovery,
			Stages:      []pipeline.Stage{pipeline.StageServer, pipeline.StagePeerInbound},
			Interceptor: r,
		},
	}
}

// NewFilter implements plugin.FilterFactory.
func (r *Interceptor) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	enabled, err := decodeEnabled(cfg)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return pipeline.FuncInterceptor{}, nil
	}
	return r, nil
}

// Descriptor returns the static plugin.Descriptor registering the panic-recovery filter provider and factory.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindFilter, Name: "recovery"},
		Version:      "0.1.0",
		Description:  "Panic-recovery filter converting unexpected handler panics into canonical CodeInternal errors",
		ConfigSchema: recoveryConfigSchema,
		New: func(_ context.Context, cfg config.Decoder, deps plugin.Resolver) (plugin.Instance, error) {
			enabled, err := decodeEnabled(cfg)
			if err != nil {
				return nil, err
			}
			ic := &Interceptor{
				Logger: slog.Default(),
				resolveLog: func() *slog.Logger {
					if deps != nil {
						for _, inst := range deps.ResolveByKind(plugin.KindTelemetry) {
							if tp, ok := inst.(telemetry.Provider); ok && tp.Logger() != nil {
								return tp.Logger()
							}
						}
					}
					return slog.Default()
				},
			}
			fp := &filterPlugin{ic: ic}
			fp.enabled.Store(enabled)
			return fp, nil
		},
	}
}

type filterPlugin struct {
	ic      *Interceptor
	enabled atomic.Bool
}

var (
	_ plugin.FilterProvider = (*filterPlugin)(nil)
	_ plugin.FilterFactory  = (*filterPlugin)(nil)
	_ plugin.Reloader       = (*filterPlugin)(nil)
	_ plugin.Inspector      = (*filterPlugin)(nil)
	_ pipeline.Interceptor  = (*filterPlugin)(nil)
)

func (fp *filterPlugin) Filters() []pipeline.FilterSpec {
	en := fp.enabled.Load()
	return []pipeline.FilterSpec{
		{
			Name:        "recovery",
			Plugin:      "interceptor/recovery",
			Priority:    pipeline.PriorityRecovery,
			Stages:      []pipeline.Stage{pipeline.StageServer, pipeline.StagePeerInbound},
			Enabled:     &en,
			Interceptor: fp.ic,
		},
	}
}

func (fp *filterPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	en := fp.enabled.Load()
	if cfg != nil {
		if _, ok := cfg.Get("enabled"); ok {
			var err error
			en, err = decodeEnabled(cfg)
			if err != nil {
				return nil, err
			}
		}
	}
	f := &recoveryRuleFilter{ic: fp.ic, defaultEnabled: fp.enabled.Load}
	f.enabled.Store(en)
	return f, nil
}

func (fp *filterPlugin) Reload(_ context.Context, cfg config.Decoder) error {
	en, err := decodeEnabled(cfg)
	if err != nil {
		return err
	}
	fp.enabled.Store(en)
	return nil
}

func (fp *filterPlugin) Inspect() any {
	return map[string]any{
		"enabled": fp.enabled.Load(),
	}
}

func (fp *filterPlugin) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if !fp.enabled.Load() {
			return next(ctx, req)
		}
		return fp.ic.WrapUnary(next)(ctx, req)
	}
}

func (fp *filterPlugin) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		if !fp.enabled.Load() {
			return next(ctx, s)
		}
		return fp.ic.WrapStream(next)(ctx, s)
	}
}

type recoveryRuleFilter struct {
	ic             *Interceptor
	defaultEnabled func() bool
	enabled        atomic.Bool
}

var (
	_ pipeline.Interceptor = (*recoveryRuleFilter)(nil)
	_ plugin.Reloader      = (*recoveryRuleFilter)(nil)
	_ plugin.Inspector     = (*recoveryRuleFilter)(nil)
)

func (f *recoveryRuleFilter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if !f.enabled.Load() {
			return next(ctx, req)
		}
		return f.ic.WrapUnary(next)(ctx, req)
	}
}

func (f *recoveryRuleFilter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		if !f.enabled.Load() {
			return next(ctx, s)
		}
		return f.ic.WrapStream(next)(ctx, s)
	}
}

func (f *recoveryRuleFilter) Reload(_ context.Context, cfg config.Decoder) error {
	en := true
	if f.defaultEnabled != nil {
		en = f.defaultEnabled()
	}
	if cfg != nil {
		if _, ok := cfg.Get("enabled"); ok {
			var err error
			en, err = decodeEnabled(cfg)
			if err != nil {
				return err
			}
		}
	}
	f.enabled.Store(en)
	return nil
}

func (f *recoveryRuleFilter) Inspect() any {
	return map[string]any{"enabled": f.enabled.Load()}
}

func decodeEnabled(cfg config.Decoder) (bool, error) {
	if cfg == nil {
		return true, nil
	}
	raw, present := cfg.Get("enabled")
	if !present || raw == nil {
		return true, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
	}
	return false, cfgval.Invalid("enabled", "expected a boolean")
}

func (r *Interceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (resp *message.Envelope, err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = r.handlePanic(ctx, unaryTarget(ctx, req), rec)
				resp = nil
			}
		}()
		return next(ctx, req)
	}
}

func (r *Interceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) (err error) {
		target := streamTarget(ctx)
		defer func() {
			if rec := recover(); rec != nil {
				err = r.handlePanic(ctx, target, rec)
			}
		}()
		var wrapped pipeline.Stream
		if s != nil {
			wrapped = &recoveryStream{Stream: s, ic: r, target: target}
		}
		return next(ctx, wrapped)
	}
}

func unaryTarget(ctx context.Context, req *message.Envelope) string {
	if req != nil {
		if fm := req.FullMethod(); fm != "" && fm != "//" {
			return fm
		}
	}
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok {
		if fm := ci.FullMethod(); fm != "" {
			return fm
		}
	}
	return "unary"
}

func streamTarget(ctx context.Context) string {
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok {
		if fm := ci.FullMethod(); fm != "" {
			return fm
		}
	}
	return "stream"
}

func (r *Interceptor) handlePanic(ctx context.Context, target string, rec any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.logger().ErrorContext(ctx, "argos handler panic recovered",
		slog.String("target", target),
		slog.String("panic", fmt.Sprint(rec)),
		slog.String("stack", string(debug.Stack())),
	)
	return errors.Newf(errors.CodeInternal, "internal error processing %s", target).
		WithDomain(errors.DomainFramework)
}

type recoveryStream struct {
	pipeline.Stream
	ic     *Interceptor
	target string
}

func (rs *recoveryStream) Unwrap() pipeline.Stream { return rs.Stream }

func (rs *recoveryStream) Send(msg *message.Envelope) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = rs.ic.handlePanic(rs.Stream.Context(), rs.target, rec)
		}
	}()
	return rs.Stream.Send(msg)
}

func (rs *recoveryStream) Recv() (msg *message.Envelope, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			msg = nil
			err = rs.ic.handlePanic(rs.Stream.Context(), rs.target, rec)
		}
	}()
	return rs.Stream.Recv()
}

func (rs *recoveryStream) CloseSend() (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = rs.ic.handlePanic(rs.Stream.Context(), rs.target, rec)
		}
	}()
	return rs.Stream.CloseSend()
}

func (rs *recoveryStream) Close() (err error) {
	cl, ok := rs.Stream.(io.Closer)
	if !ok {
		return nil
	}
	defer func() {
		if rec := recover(); rec != nil {
			err = rs.ic.handlePanic(rs.Stream.Context(), rs.target, rec)
		}
	}()
	return cl.Close()
}
