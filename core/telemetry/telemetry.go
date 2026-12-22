// Package telemetry defines zero-dependency observability hooks and stdlib slog
// trace correlation so core and standard plugins stay free of OTel SDK imports.
package telemetry

import (
	"context"
	"log/slog"
	"slices"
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

// ContextMeter is an optional extension of Meter that accepts a context.Context
// so implementations (such as OTel) can associate active trace exemplars with metrics.
type ContextMeter interface {
	Meter
	CounterContext(ctx context.Context, name string, delta int64, attrs ...Attr)
	HistogramContext(ctx context.Context, name string, value float64, attrs ...Attr)
	UpDownContext(ctx context.Context, name string, delta int64, attrs ...Attr)
}

// RecordCounter records a counter delta using ContextMeter when supported by m.
func RecordCounter(ctx context.Context, m Meter, name string, delta int64, attrs ...Attr) {
	if m == nil {
		return
	}
	if cm, ok := m.(ContextMeter); ok {
		cm.CounterContext(ctx, name, delta, attrs...)
		return
	}
	m.Counter(name, delta, attrs...)
}

// RecordHistogram records a histogram value using ContextMeter when supported by m.
func RecordHistogram(ctx context.Context, m Meter, name string, value float64, attrs ...Attr) {
	if m == nil {
		return
	}
	if cm, ok := m.(ContextMeter); ok {
		cm.HistogramContext(ctx, name, value, attrs...)
		return
	}
	m.Histogram(name, value, attrs...)
}

// RecordUpDown records an up-down counter delta using ContextMeter when supported by m.
func RecordUpDown(ctx context.Context, m Meter, name string, delta int64, attrs ...Attr) {
	if m == nil {
		return
	}
	if cm, ok := m.(ContextMeter); ok {
		cm.UpDownContext(ctx, name, delta, attrs...)
		return
	}
	m.UpDown(name, delta, attrs...)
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
	return &traceSlogHandler{root: inner, inner: inner}
}

type slogGroupStep struct {
	name  string
	attrs []slog.Attr
}

type traceSlogHandler struct {
	root   slog.Handler
	inner  slog.Handler
	groups []slogGroupStep
}

func (h *traceSlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *traceSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	sc, ok := SpanContextFromContext(ctx)
	if !ok {
		return h.inner.Handle(ctx, r)
	}
	if len(h.groups) == 0 {
		cloned := r.Clone()
		if sc.TraceID != "" {
			cloned.AddAttrs(slog.String("trace_id", sc.TraceID))
		}
		if sc.SpanID != "" {
			cloned.AddAttrs(slog.String("span_id", sc.SpanID))
		}
		return h.inner.Handle(ctx, cloned)
	}

	// Reconstruct nested groups on root so trace_id and span_id stay at the top level.
	lastIdx := len(h.groups) - 1
	innermost := make([]slog.Attr, 0, len(h.groups[lastIdx].attrs)+r.NumAttrs())
	innermost = appendNonEmptySlogAttrs(innermost, h.groups[lastIdx].attrs...)
	r.Attrs(func(a slog.Attr) bool {
		innermost = appendNonEmptySlogAttrs(innermost, a)
		return true
	})
	cur := slog.Attr{
		Key:   h.groups[lastIdx].name,
		Value: slog.GroupValue(innermost...),
	}
	for i := lastIdx - 1; i >= 0; i-- {
		stepAttrs := make([]slog.Attr, 0, len(h.groups[i].attrs)+1)
		stepAttrs = appendNonEmptySlogAttrs(stepAttrs, h.groups[i].attrs...)
		if len(cur.Value.Group()) > 0 {
			stepAttrs = append(stepAttrs, cur)
		}
		cur = slog.Attr{
			Key:   h.groups[i].name,
			Value: slog.GroupValue(stepAttrs...),
		}
	}

	rootRec := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	if sc.TraceID != "" {
		rootRec.AddAttrs(slog.String("trace_id", sc.TraceID))
	}
	if sc.SpanID != "" {
		rootRec.AddAttrs(slog.String("span_id", sc.SpanID))
	}
	if len(cur.Value.Group()) > 0 {
		rootRec.AddAttrs(cur)
	}
	return h.root.Handle(ctx, rootRec)
}

func appendNonEmptySlogAttrs(dst []slog.Attr, attrs ...slog.Attr) []slog.Attr {
	for _, a := range attrs {
		a.Value = a.Value.Resolve()
		if a.Equal(slog.Attr{}) {
			continue
		}
		if a.Value.Kind() == slog.KindGroup {
			sub := appendNonEmptySlogAttrs(nil, a.Value.Group()...)
			if len(sub) == 0 {
				continue
			}
			if a.Key == "" {
				dst = append(dst, sub...)
				continue
			}
			a.Value = slog.GroupValue(sub...)
		}
		dst = append(dst, a)
	}
	return dst
}

func (h *traceSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	if len(h.groups) == 0 {
		next := h.inner.WithAttrs(attrs)
		return &traceSlogHandler{root: next, inner: next}
	}
	groupsCopy := make([]slogGroupStep, len(h.groups))
	for i := range h.groups {
		groupsCopy[i] = slogGroupStep{
			name:  h.groups[i].name,
			attrs: slices.Clone(h.groups[i].attrs),
		}
	}
	last := len(groupsCopy) - 1
	groupsCopy[last].attrs = append(groupsCopy[last].attrs, attrs...)
	return &traceSlogHandler{
		root:   h.root,
		inner:  h.inner.WithAttrs(attrs),
		groups: groupsCopy,
	}
}

func (h *traceSlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groupsCopy := make([]slogGroupStep, len(h.groups), len(h.groups)+1)
	for i := range h.groups {
		groupsCopy[i] = slogGroupStep{
			name:  h.groups[i].name,
			attrs: slices.Clone(h.groups[i].attrs),
		}
	}
	groupsCopy = append(groupsCopy, slogGroupStep{name: name})
	return &traceSlogHandler{
		root:   h.root,
		inner:  h.inner.WithGroup(name),
		groups: groupsCopy,
	}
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
