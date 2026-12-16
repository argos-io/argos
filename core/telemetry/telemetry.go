// Package telemetry defines zero-dependency observability hooks and stdlib slog
// trace correlation so core and standard plugins stay free of OTel SDK imports.
package telemetry

import (
	"context"
	"log/slog"
)

// SpanKind mirrors OpenTelemetry SpanKind values without external dependencies.
type SpanKind uint8

const (
	SpanKindInternal SpanKind = iota + 1
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

// Attr is a structured telemetry key-value attribute.
type Attr struct {
	Key   string
	Value any
}

// SpanContext carries trace correlation identifiers.
type SpanContext struct {
	TraceID string
	SpanID  string
	Remote  bool
}

// Span represents an active tracing span.
type Span interface {
	End(err error)
	SetAttributes(attrs ...Attr)
	RecordError(err error)
	SpanContext() SpanContext
}

// Tracer starts spans for inbound/outbound operations.
type Tracer interface {
	Start(ctx context.Context, name string, kind SpanKind, attrs ...Attr) (context.Context, Span)
}

// Meter records counters, histograms, and gauges.
type Meter interface {
	Counter(name string, delta int64, attrs ...Attr)
	Histogram(name string, value float64, attrs ...Attr)
	UpDown(name string, delta int64, attrs ...Attr)
}

// Propagator injects and extracts cross-process trace context headers.
type Propagator interface {
	Inject(ctx context.Context, carrier map[string][]string)
	Extract(ctx context.Context, carrier map[string][]string) context.Context
}

// Provider aggregates Tracer, Meter, Propagator, and slog Logger for an App.
type Provider interface {
	Tracer() Tracer
	Meter() Meter
	Propagator() Propagator
	Logger() *slog.Logger
	Flush(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

type spanContextKey struct{}

// WithSpanContext attaches sc to ctx for slog correlation and propagation.
func WithSpanContext(ctx context.Context, sc SpanContext) context.Context {
	return context.WithValue(ctx, spanContextKey{}, sc)
}

// SpanContextFromContext retrieves the active SpanContext from ctx, if present.
func SpanContextFromContext(ctx context.Context) (SpanContext, bool) {
	if ctx == nil {
		return SpanContext{}, false
	}
	sc, ok := ctx.Value(spanContextKey{}).(SpanContext)
	return sc, ok && (sc.TraceID != "" || sc.SpanID != "")
}

// WrapSlogHandler wraps inner so every log entry automatically receives trace_id and span_id when active.
func WrapSlogHandler(inner slog.Handler) slog.Handler {
	if inner == nil {
		return nil
	}
	return &traceSlogHandler{inner: inner}
}

type traceSlogHandler struct {
	inner slog.Handler
}

func (h *traceSlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *traceSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc, ok := SpanContextFromContext(ctx); ok {
		cloned := r.Clone()
		if sc.TraceID != "" {
			cloned.AddAttrs(slog.String("trace_id", sc.TraceID))
		}
		if sc.SpanID != "" {
			cloned.AddAttrs(slog.String("span_id", sc.SpanID))
		}
		return h.inner.Handle(ctx, cloned)
	}
	return h.inner.Handle(ctx, r)
}

func (h *traceSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceSlogHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h *traceSlogHandler) WithGroup(name string) slog.Handler {
	return &traceSlogHandler{inner: h.inner.WithGroup(name)}
}

// NoopProvider returns a lightweight Provider using logger (or slog.Default()).
func NoopProvider(logger *slog.Logger) Provider {
	if logger == nil {
		logger = slog.Default()
	}
	return &noopProvider{logger: logger}
}

type noopProvider struct {
	logger *slog.Logger
}

func (p *noopProvider) Tracer() Tracer                 { return noopTracer{} }
func (p *noopProvider) Meter() Meter                   { return noopMeter{} }
func (p *noopProvider) Propagator() Propagator         { return noopPropagator{} }
func (p *noopProvider) Logger() *slog.Logger           { return p.logger }
func (p *noopProvider) Flush(context.Context) error    { return nil }
func (p *noopProvider) Shutdown(context.Context) error { return nil }

type noopTracer struct{}

func (noopTracer) Start(ctx context.Context, _ string, _ SpanKind, _ ...Attr) (context.Context, Span) {
	return ctx, noopSpan{}
}

type noopSpan struct{}

func (noopSpan) End(error)                {}
func (noopSpan) SetAttributes(...Attr)    {}
func (noopSpan) RecordError(error)        {}
func (noopSpan) SpanContext() SpanContext { return SpanContext{} }

type noopMeter struct{}

func (noopMeter) Counter(string, int64, ...Attr)     {}
func (noopMeter) Histogram(string, float64, ...Attr) {}
func (noopMeter) UpDown(string, int64, ...Attr)      {}

type noopPropagator struct{}

func (noopPropagator) Inject(context.Context, map[string][]string) {}
func (noopPropagator) Extract(ctx context.Context, _ map[string][]string) context.Context {
	return ctx
}
