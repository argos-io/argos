// Package otelplugin implements isolated per-App OpenTelemetry tracing, metrics,
// W3C TraceContext/Baggage propagation, slog trace correlation, and schema-driven
// PII scrubbing with zero dependency on any third-party RPC framework.
package otelplugin

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/telemetry"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// Options configures an isolated OpenTelemetry telemetry.Provider instance.
type Options struct {
	ServiceName    string
	ServiceVersion string
	SpanExporter   sdktrace.SpanExporter
	SpanProcessor  sdktrace.SpanProcessor
	MetricReader   sdkmetric.Reader
	Logger         *slog.Logger
	Redactor       security.Redactor
}

// Provider implements core/telemetry.Provider and plugin.Stopper backed by
// isolated per-App OTel TracerProvider & MeterProvider instances (zero global state).
type Provider struct {
	tp     *sdktrace.TracerProvider
	mp     *sdkmetric.MeterProvider
	tracer *otelTracer
	meter  *otelMeter
	prop   *otelPropagator
	logger *slog.Logger
}

var (
	_ telemetry.Provider = (*Provider)(nil)
	_ plugin.Stopper     = (*Provider)(nil)
)

// NewProvider constructs an isolated OTel Provider with zero global OTel state mutation.
func NewProvider(opts Options) *Provider {
	svcName := opts.ServiceName
	if svcName == "" {
		svcName = "argos-service"
	}
	resAttrs := []attribute.KeyValue{
		semconv.ServiceName(svcName),
	}
	if opts.ServiceVersion != "" {
		resAttrs = append(resAttrs, semconv.ServiceVersion(opts.ServiceVersion))
	}
	res := resource.NewSchemaless(resAttrs...)

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
	}
	if opts.SpanProcessor != nil {
		traceOpts = append(traceOpts, sdktrace.WithSpanProcessor(opts.SpanProcessor))
	} else if opts.SpanExporter != nil {
		traceOpts = append(traceOpts, sdktrace.WithBatcher(opts.SpanExporter))
	}
	tp := sdktrace.NewTracerProvider(traceOpts...)

	var mp *sdkmetric.MeterProvider
	var otelMt otelmetric.Meter
	if opts.MetricReader != nil {
		mp = sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res),
			sdkmetric.WithReader(opts.MetricReader),
		)
		otelMt = mp.Meter("github.com/argos-io/argos")
	} else {
		otelMt = noop.NewMeterProvider().Meter("github.com/argos-io/argos")
	}

	baseLogger := opts.Logger
	if baseLogger == nil {
		baseLogger = slog.Default()
	}
	correlatedLogger := slog.New(telemetry.WrapSlogHandler(baseLogger.Handler()))

	return &Provider{
		tp:     tp,
		mp:     mp,
		tracer: &otelTracer{inner: tp.Tracer("github.com/argos-io/argos")},
		meter: &otelMeter{
			inner:      otelMt,
			counters:   make(map[string]otelmetric.Int64Counter),
			histograms: make(map[string]otelmetric.Float64Histogram),
			upDowns:    make(map[string]otelmetric.Int64UpDownCounter),
		},
		prop: &otelPropagator{
			inner: propagation.NewCompositeTextMapPropagator(
				propagation.TraceContext{},
				propagation.Baggage{},
			),
		},
		logger: correlatedLogger,
	}
}

func (p *Provider) Tracer() telemetry.Tracer         { return p.tracer }
func (p *Provider) Meter() telemetry.Meter           { return p.meter }
func (p *Provider) Propagator() telemetry.Propagator { return p.prop }
func (p *Provider) Logger() *slog.Logger             { return p.logger }

func (p *Provider) Flush(ctx context.Context) error {
	var firstErr error
	if p.tp != nil {
		if err := p.tp.ForceFlush(ctx); err != nil {
			firstErr = err
		}
	}
	if p.mp != nil {
		if err := p.mp.ForceFlush(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Provider) Shutdown(ctx context.Context) error {
	var firstErr error
	if p.tp != nil {
		if err := p.tp.Shutdown(ctx); err != nil {
			firstErr = err
		}
	}
	if p.mp != nil {
		if err := p.mp.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Provider) Stop(ctx context.Context) error {
	return p.Shutdown(ctx)
}

type otelTracer struct {
	inner oteltrace.Tracer
}

func (t *otelTracer) Start(ctx context.Context, name string, kind telemetry.SpanKind, attrs ...telemetry.Attr) (context.Context, telemetry.Span) {
	otelCtx, sp := t.inner.Start(
		ctx,
		name,
		oteltrace.WithSpanKind(mapSpanKind(kind)),
		oteltrace.WithAttributes(toOTelAttrs(attrs)...),
	)
	sc := sp.SpanContext()
	if sc.IsValid() {
		otelCtx = telemetry.WithSpanContext(otelCtx, telemetry.SpanContext{
			TraceID: sc.TraceID().String(),
			SpanID:  sc.SpanID().String(),
			Remote:  sc.IsRemote(),
		})
	}
	return otelCtx, &otelSpan{span: sp}
}

type otelSpan struct {
	span oteltrace.Span
}

func (s *otelSpan) End(err error) {
	if err != nil {
		ae := errors.From(err)
		s.span.RecordError(err)
		s.span.SetStatus(otelcodes.Error, ae.Message)
		s.span.SetAttributes(attribute.String("rpc.status_code", ae.Code.String()))
	} else {
		s.span.SetStatus(otelcodes.Ok, "")
		s.span.SetAttributes(attribute.String("rpc.status_code", "ok"))
	}
	s.span.End()
}

func (s *otelSpan) SetAttributes(attrs ...telemetry.Attr) {
	s.span.SetAttributes(toOTelAttrs(attrs)...)
}

func (s *otelSpan) RecordError(err error) {
	if err != nil {
		s.span.RecordError(err)
	}
}

func (s *otelSpan) SpanContext() telemetry.SpanContext {
	sc := s.span.SpanContext()
	if !sc.IsValid() {
		return telemetry.SpanContext{}
	}
	return telemetry.SpanContext{
		TraceID: sc.TraceID().String(),
		SpanID:  sc.SpanID().String(),
		Remote:  sc.IsRemote(),
	}
}

type otelMeter struct {
	inner      otelmetric.Meter
	mu         sync.RWMutex
	counters   map[string]otelmetric.Int64Counter
	histograms map[string]otelmetric.Float64Histogram
	upDowns    map[string]otelmetric.Int64UpDownCounter
}

func (m *otelMeter) Counter(name string, delta int64, attrs ...telemetry.Attr) {
	c := m.getCounter(name)
	if c != nil {
		c.Add(context.Background(), delta, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
	}
}

func (m *otelMeter) Histogram(name string, value float64, attrs ...telemetry.Attr) {
	h := m.getHistogram(name)
	if h != nil {
		h.Record(context.Background(), value, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
	}
}

func (m *otelMeter) UpDown(name string, delta int64, attrs ...telemetry.Attr) {
	u := m.getUpDown(name)
	if u != nil {
		u.Add(context.Background(), delta, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
	}
}

func (m *otelMeter) getCounter(name string) otelmetric.Int64Counter {
	m.mu.RLock()
	c, ok := m.counters[name]
	m.mu.RUnlock()
	if ok {
		return c
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok = m.counters[name]; ok {
		return c
	}
	c, err := m.inner.Int64Counter(name)
	if err != nil {
		return nil
	}
	m.counters[name] = c
	return c
}

func (m *otelMeter) getHistogram(name string) otelmetric.Float64Histogram {
	m.mu.RLock()
	h, ok := m.histograms[name]
	m.mu.RUnlock()
	if ok {
		return h
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if h, ok = m.histograms[name]; ok {
		return h
	}
	h, err := m.inner.Float64Histogram(name)
	if err != nil {
		return nil
	}
	m.histograms[name] = h
	return h
}

func (m *otelMeter) getUpDown(name string) otelmetric.Int64UpDownCounter {
	m.mu.RLock()
	u, ok := m.upDowns[name]
	m.mu.RUnlock()
	if ok {
		return u
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if u, ok = m.upDowns[name]; ok {
		return u
	}
	u, err := m.inner.Int64UpDownCounter(name)
	if err != nil {
		return nil
	}
	m.upDowns[name] = u
	return u
}

type otelPropagator struct {
	inner propagation.TextMapPropagator
}

func (p *otelPropagator) Inject(ctx context.Context, carrier map[string][]string) {
	if carrier == nil {
		return
	}
	p.inner.Inject(ctx, metadataCarrier{md: carrier})
}

func (p *otelPropagator) Extract(ctx context.Context, carrier map[string][]string) context.Context {
	if len(carrier) == 0 {
		return ctx
	}
	return p.inner.Extract(ctx, metadataCarrier{md: carrier})
}

type metadataCarrier struct {
	md map[string][]string
}

func (c metadataCarrier) Get(key string) string {
	if vals := c.md[strings.ToLower(key)]; len(vals) > 0 {
		return vals[0]
	}
	for k, vals := range c.md {
		if strings.EqualFold(k, key) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func (c metadataCarrier) Set(key, value string) {
	c.md[strings.ToLower(key)] = []string{value}
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c.md))
	for k := range c.md {
		keys = append(keys, k)
	}
	return keys
}

// ServerInterceptor returns a bidirectional telemetry Interceptor extracting upstream
// W3C TraceContext/Baggage, recording Server Spans & Metrics, and masking PII on logs.
func ServerInterceptor(tp telemetry.Provider, redactor security.Redactor) pipeline.Interceptor {
	if tp == nil {
		tp = telemetry.NoopProvider(nil)
	}
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var meta map[string][]string
				if req != nil {
					meta = req.Meta
				}
				ctx = tp.Propagator().Extract(ctx, meta)

				svc, meth, protoName, sensitive := extractCallAttrs(ctx, req)
				fullMethod := svc + "/" + meth
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindServer,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				tp.Meter().UpDown("argos.server.inflight", 1, telemetry.Attr{Key: "rpc.service", Value: svc})
				defer tp.Meter().UpDown("argos.server.inflight", -1, telemetry.Attr{Key: "rpc.service", Value: svc})

				var loggedBody any
				if req != nil && req.Body != nil {
					loggedBody = req.Body
					if redactor != nil {
						loggedBody = redactor.Redact(sensitive, req.Body)
					}
				}
				var loggedMeta any = meta
				if redactor != nil && len(meta) > 0 {
					loggedMeta = redactor.RedactMeta(sensitive, meta)
				}
				tp.Logger().InfoContext(spanCtx, "argos.server.request",
					slog.String("service", svc),
					slog.String("method", meth),
					slog.String("protocol", protoName),
					slog.Any("meta", loggedMeta),
					slog.Any("body", loggedBody),
				)

				resp, err := next(spanCtx, req)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				tp.Meter().Counter("argos.server.requests", 1,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "rpc.status_code", Value: statusStr},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)
				tp.Meter().Histogram("argos.server.duration_ms", elapsedMS,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				endErr := err
				if err != nil && redactor != nil && len(sensitive) > 0 {
					ae := errors.From(err).Clone()
					for i := range ae.Details {
						if len(ae.Details[i].Debug) > 0 {
							if scrubbed, ok := redactor.Redact(sensitive, ae.Details[i].Debug).(map[string]any); ok {
								ae.Details[i].Debug = scrubbed
							}
						}
					}
					endErr = ae
				}
				sp.End(endErr)
				return resp, err
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				var meta map[string][]string
				if s != nil {
					meta = s.Meta()
				}
				ctx = tp.Propagator().Extract(ctx, meta)

				svc, meth, protoName, _ := extractCallAttrs(ctx, nil)
				fullMethod := svc + "/" + meth
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindServer,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				tp.Meter().UpDown("argos.server.inflight", 1, telemetry.Attr{Key: "rpc.service", Value: svc})
				defer tp.Meter().UpDown("argos.server.inflight", -1, telemetry.Attr{Key: "rpc.service", Value: svc})

				if s != nil {
					s = pipeline.WithStreamContext(s, spanCtx)
				}
				err := next(spanCtx, s)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				tp.Meter().Counter("argos.server.requests", 1,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "rpc.status_code", Value: statusStr},
				)
				tp.Meter().Histogram("argos.server.duration_ms", elapsedMS,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
				)
				sp.End(err)
				return err
			}
		},
	}
}

// ClientInterceptor returns a bidirectional telemetry Interceptor starting Client Spans,
// injecting W3C traceparent/tracestate/baggage headers, and recording Client metrics.
func ClientInterceptor(tp telemetry.Provider, _ security.Redactor) pipeline.Interceptor {
	if tp == nil {
		tp = telemetry.NoopProvider(nil)
	}
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				svc, meth, protoName, _ := extractCallAttrs(ctx, req)
				fullMethod := svc + "/" + meth
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindClient,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				outReq := req
				if req != nil {
					outReq = req.Clone()
				} else {
					outReq = &message.Envelope{}
				}
				outReq.Meta = message.EnsureMetadata(outReq.Meta)
				tp.Propagator().Inject(spanCtx, outReq.Meta)

				resp, err := next(spanCtx, outReq)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				tp.Meter().Counter("argos.client.requests", 1,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "rpc.status_code", Value: statusStr},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)
				tp.Meter().Histogram("argos.client.duration_ms", elapsedMS,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)
				sp.End(err)
				return resp, err
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				svc, meth, protoName, _ := extractCallAttrs(ctx, nil)
				fullMethod := svc + "/" + meth
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindClient,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				if s != nil {
					if m := s.Meta(); m != nil {
						tp.Propagator().Inject(spanCtx, m)
					}
					s = pipeline.WithStreamContext(s, spanCtx)
				}
				err := next(spanCtx, s)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				tp.Meter().Counter("argos.client.requests", 1,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "rpc.status_code", Value: statusStr},
				)
				tp.Meter().Histogram("argos.client.duration_ms", elapsedMS,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
				)
				sp.End(err)
				return err
			}
		},
	}
}

func extractCallAttrs(ctx context.Context, env *message.Envelope) (svc, meth, protoName string, sensitive []string) {
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok {
		svc = ci.Service
		meth = ci.Method
		protoName = ci.Protocol
		if ci.Operation != nil {
			sensitive = ci.Operation.SensitiveFields
		}
	}
	if env != nil {
		if svc == "" {
			svc = env.Service
		}
		if meth == "" {
			meth = env.Method
		}
	}
	return svc, meth, protoName, sensitive
}

func mapSpanKind(k telemetry.SpanKind) oteltrace.SpanKind {
	switch k {
	case telemetry.SpanKindServer:
		return oteltrace.SpanKindServer
	case telemetry.SpanKindClient:
		return oteltrace.SpanKindClient
	case telemetry.SpanKindProducer:
		return oteltrace.SpanKindProducer
	case telemetry.SpanKindConsumer:
		return oteltrace.SpanKindConsumer
	default:
		return oteltrace.SpanKindInternal
	}
}

func toOTelAttrs(attrs []telemetry.Attr) []attribute.KeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]attribute.KeyValue, 0, len(attrs))
	for _, a := range attrs {
		switch v := a.Value.(type) {
		case string:
			out = append(out, attribute.String(a.Key, v))
		case bool:
			out = append(out, attribute.Bool(a.Key, v))
		case int:
			out = append(out, attribute.Int(a.Key, v))
		case int64:
			out = append(out, attribute.Int64(a.Key, v))
		case float64:
			out = append(out, attribute.Float64(a.Key, v))
		default:
			out = append(out, attribute.String(a.Key, fmt.Sprint(v)))
		}
	}
	return out
}
