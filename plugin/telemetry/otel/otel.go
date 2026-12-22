// Package otelplugin implements isolated per-App OpenTelemetry tracing, metrics,
// W3C TraceContext/Baggage propagation, slog trace correlation, and schema-driven
// PII scrubbing with zero dependency on any third-party RPC framework.
package otelplugin

import (
	"context"
	stderrors "errors"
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
	"go.opentelemetry.io/otel/sdk/metric/exemplar"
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
	Sampler        sdktrace.Sampler
	SpanLimits     *sdktrace.SpanLimits
	MetricReader   sdkmetric.Reader
	Logger         *slog.Logger
	Redactor       security.Redactor
}

// Provider implements core/telemetry.Provider and plugin.Stopper backed by
// isolated per-App OTel TracerProvider & MeterProvider instances (zero global state).
type Provider struct {
	tp       *sdktrace.TracerProvider
	mp       *sdkmetric.MeterProvider
	tracer   *otelTracer
	meter    *otelMeter
	prop     *otelPropagator
	logger   *slog.Logger
	redactor security.Redactor

	mu         sync.Mutex
	isShutdown bool
}

var (
	_ telemetry.Provider = (*Provider)(nil)
	_ plugin.Stopper     = (*Provider)(nil)
)

// defaultSpanLimits returns explicit OTel default SpanLimits without calling
// sdktrace.NewSpanLimits() (which implicitly reads OTEL_SPAN_* environment variables).
func defaultSpanLimits() sdktrace.SpanLimits {
	return sdktrace.SpanLimits{
		AttributeValueLengthLimit:   sdktrace.DefaultAttributeValueLengthLimit,
		AttributeValueDepthLimit:    sdktrace.DefaultAttributeValueDepthLimit,
		AttributeCountLimit:         sdktrace.DefaultAttributeCountLimit,
		EventCountLimit:             sdktrace.DefaultEventCountLimit,
		LinkCountLimit:              sdktrace.DefaultLinkCountLimit,
		AttributePerEventCountLimit: sdktrace.DefaultAttributePerEventCountLimit,
		AttributePerLinkCountLimit:  sdktrace.DefaultAttributePerLinkCountLimit,
	}
}

// NewProvider constructs an isolated OTel Provider with zero global OTel state mutation
// and zero implicit environment-variable reads (Sampler, SpanLimits, ExemplarFilter,
// and BatchSpanProcessor settings are always supplied explicitly).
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

	sampler := opts.Sampler
	if sampler == nil {
		sampler = sdktrace.ParentBased(sdktrace.AlwaysSample())
	}
	limits := defaultSpanLimits()
	if opts.SpanLimits != nil {
		limits = *opts.SpanLimits
	}

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
		sdktrace.WithRawSpanLimits(limits),
	}
	if opts.SpanProcessor != nil {
		traceOpts = append(traceOpts, sdktrace.WithSpanProcessor(opts.SpanProcessor))
	} else if opts.SpanExporter != nil {
		traceOpts = append(traceOpts, sdktrace.WithBatcher(
			opts.SpanExporter,
			sdktrace.WithBatchTimeout(sdktrace.DefaultScheduleDelay*time.Millisecond),
			sdktrace.WithExportTimeout(sdktrace.DefaultExportTimeout*time.Millisecond),
			sdktrace.WithMaxExportBatchSize(sdktrace.DefaultMaxExportBatchSize),
			sdktrace.WithMaxQueueSize(sdktrace.DefaultMaxQueueSize),
		))
	}
	tp := sdktrace.NewTracerProvider(traceOpts...)

	var mp *sdkmetric.MeterProvider
	var otelMt otelmetric.Meter
	if opts.MetricReader != nil {
		mp = sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res),
			sdkmetric.WithReader(opts.MetricReader),
			sdkmetric.WithExemplarFilter(exemplar.TraceBasedFilter),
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
		tp:       tp,
		mp:       mp,
		tracer:   &otelTracer{inner: tp.Tracer("github.com/argos-io/argos"), redactor: opts.Redactor},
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
		logger:   correlatedLogger,
		redactor: opts.Redactor,
	}
}

func (p *Provider) Tracer() telemetry.Tracer         { return p.tracer }
func (p *Provider) Meter() telemetry.Meter           { return p.meter }
func (p *Provider) Propagator() telemetry.Propagator { return p.prop }
func (p *Provider) Logger() *slog.Logger             { return p.logger }

func wrapLifecycleError(msg string, err error) error {
	if err == nil {
		return nil
	}
	var ae *errors.Error
	if stderrors.As(err, &ae) {
		return ae
	}
	code := errors.CodeInternal
	if stderrors.Is(err, context.DeadlineExceeded) {
		code = errors.CodeDeadlineExceeded
	} else if stderrors.Is(err, context.Canceled) {
		code = errors.CodeCanceled
	}
	return errors.Wrap(code, msg, err).WithDomain(errors.DomainFramework)
}

func (p *Provider) Flush(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.isShutdown {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()

	var firstErr error
	if p.tp != nil {
		if err := p.tp.ForceFlush(ctx); err != nil && !stderrors.Is(err, sdkmetric.ErrReaderShutdown) {
			firstErr = err
		}
	}
	if p.mp != nil {
		if err := p.mp.ForceFlush(ctx); err != nil && !stderrors.Is(err, sdkmetric.ErrReaderShutdown) && firstErr == nil {
			firstErr = err
		}
	}
	return wrapLifecycleError("otel flush failed", firstErr)
}

func (p *Provider) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.isShutdown {
		p.mu.Unlock()
		return nil
	}
	p.isShutdown = true
	p.mu.Unlock()

	var firstErr error
	if p.tp != nil {
		if err := p.tp.Shutdown(ctx); err != nil {
			firstErr = err
		}
	}
	if p.mp != nil {
		if err := p.mp.Shutdown(ctx); err != nil && !stderrors.Is(err, sdkmetric.ErrReaderShutdown) && firstErr == nil {
			firstErr = err
		}
	}
	return wrapLifecycleError("otel shutdown failed", firstErr)
}

func (p *Provider) Stop(ctx context.Context) error {
	return p.Shutdown(ctx)
}

func resolveRedactor(tp telemetry.Provider, redactor security.Redactor) security.Redactor {
	if redactor != nil {
		return redactor
	}
	if p, ok := tp.(*Provider); ok && p != nil {
		return p.redactor
	}
	return nil
}

type otelTracer struct {
	inner    oteltrace.Tracer
	redactor security.Redactor
}

func (t *otelTracer) Start(ctx context.Context, name string, kind telemetry.SpanKind, attrs ...telemetry.Attr) (context.Context, telemetry.Span) {
	otelCtx, sp := t.inner.Start(
		ctx,
		name,
		oteltrace.WithSpanKind(mapSpanKind(kind)),
		oteltrace.WithAttributes(toOTelAttrsWithRedactor(attrs, t.redactor)...),
	)
	sc := sp.SpanContext()
	if sc.IsValid() {
		otelCtx = telemetry.WithSpanContext(otelCtx, telemetry.SpanContext{
			TraceID: sc.TraceID().String(),
			SpanID:  sc.SpanID().String(),
			Remote:  sc.IsRemote(),
		})
	}
	return otelCtx, &otelSpan{span: sp, redactor: t.redactor}
}

type otelSpan struct {
	span     oteltrace.Span
	redactor security.Redactor
}

func (s *otelSpan) End(err error) {
	if err != nil {
		ae := sanitizeErrorForSpan(err, s.redactor, nil)
		s.span.RecordError(ae)
		s.span.SetStatus(otelcodes.Error, ae.Message)
		s.span.SetAttributes(attribute.String("rpc.status_code", ae.Code.String()))
	} else {
		s.span.SetStatus(otelcodes.Ok, "")
		s.span.SetAttributes(attribute.String("rpc.status_code", "ok"))
	}
	s.span.End()
}

func (s *otelSpan) SetAttributes(attrs ...telemetry.Attr) {
	s.span.SetAttributes(toOTelAttrsWithRedactor(attrs, s.redactor)...)
}

func (s *otelSpan) RecordError(err error) {
	if err != nil {
		ae := sanitizeErrorForSpan(err, s.redactor, nil)
		s.span.RecordError(ae)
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

// sanitizeErrorForSpan clones err as a canonical *errors.Error, strips internal
// Cause so raw internal connection strings / secrets never leak into span
// exception events, and scrubs Details & JSON messages via redactor when present.
func sanitizeErrorForSpan(err error, redactor security.Redactor, sensitive []string) *errors.Error {
	if err == nil {
		return nil
	}
	ae := errors.From(err).Clone()
	ae.Cause = nil
	if redactor != nil {
		for i := range ae.Details {
			if len(ae.Details[i].Debug) > 0 {
				if scrubbed, ok := redactor.Redact(sensitive, ae.Details[i].Debug).(map[string]any); ok {
					ae.Details[i].Debug = scrubbed
				}
			}
			if len(ae.Details[i].Value) > 0 {
				if scrubbed, ok := redactor.Redact(sensitive, ae.Details[i].Value).([]byte); ok {
					ae.Details[i].Value = scrubbed
				}
			}
		}
		if len(ae.Message) > 0 && (ae.Message[0] == '{' || ae.Message[0] == '[') {
			if scrubbed, ok := redactor.Redact(sensitive, []byte(ae.Message)).([]byte); ok {
				ae.Message = string(scrubbed)
			}
		}
	}
	return ae
}

type otelMeter struct {
	inner      otelmetric.Meter
	mu         sync.RWMutex
	counters   map[string]otelmetric.Int64Counter
	histograms map[string]otelmetric.Float64Histogram
	upDowns    map[string]otelmetric.Int64UpDownCounter
}

var _ telemetry.ContextMeter = (*otelMeter)(nil)

func (m *otelMeter) Counter(name string, delta int64, attrs ...telemetry.Attr) {
	m.CounterContext(context.Background(), name, delta, attrs...)
}

func (m *otelMeter) CounterContext(ctx context.Context, name string, delta int64, attrs ...telemetry.Attr) {
	if ctx == nil {
		ctx = context.Background()
	}
	c := m.getCounter(name)
	if c != nil {
		c.Add(ctx, delta, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
	}
}

func (m *otelMeter) Histogram(name string, value float64, attrs ...telemetry.Attr) {
	m.HistogramContext(context.Background(), name, value, attrs...)
}

func (m *otelMeter) HistogramContext(ctx context.Context, name string, value float64, attrs ...telemetry.Attr) {
	if ctx == nil {
		ctx = context.Background()
	}
	h := m.getHistogram(name)
	if h != nil {
		h.Record(ctx, value, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
	}
}

func (m *otelMeter) UpDown(name string, delta int64, attrs ...telemetry.Attr) {
	m.UpDownContext(context.Background(), name, delta, attrs...)
}

func (m *otelMeter) UpDownContext(ctx context.Context, name string, delta int64, attrs ...telemetry.Attr) {
	if ctx == nil {
		ctx = context.Background()
	}
	u := m.getUpDown(name)
	if u != nil {
		u.Add(ctx, delta, otelmetric.WithAttributes(toOTelAttrs(attrs)...))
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

// InterceptorOption tunes ServerInterceptor behavior.
type InterceptorOption func(*interceptorConfig)

type interceptorConfig struct {
	logBodies bool
}

// WithRequestBodyLogging opts in to including the (redacted) request body in
// the Debug-level "argos.server.request" log record. Bodies are never logged
// by default because schema-declared SensitiveFields cannot cover every PII
// shape a payload may carry.
func WithRequestBodyLogging(enabled bool) InterceptorOption {
	return func(c *interceptorConfig) { c.logBodies = enabled }
}

// sensitiveHeaderNames are always masked in request logs, independent of any
// configured security.Redactor.
var sensitiveHeaderNames = map[string]struct{}{
	"authorization":       {},
	"proxy-authorization": {},
	"cookie":              {},
	"set-cookie":          {},
	"x-api-key":           {},
}

const headerMask = "***REDACTED***"

func isSensitiveHeader(name string) bool {
	n := strings.ToLower(name)
	if _, ok := sensitiveHeaderNames[n]; ok {
		return true
	}
	return strings.Contains(n, "token") || strings.Contains(n, "secret") || strings.Contains(n, "password")
}

// maskSensitiveHeaders returns a copy of meta with credential-bearing headers masked.
func maskSensitiveHeaders(meta map[string][]string) map[string][]string {
	out := make(map[string][]string, len(meta))
	for k, vals := range meta {
		if isSensitiveHeader(k) {
			out[k] = []string{headerMask}
			continue
		}
		out[k] = append([]string(nil), vals...)
	}
	return out
}

func sanitizeMeta(meta map[string][]string, redactor security.Redactor, sensitive []string) map[string][]string {
	out := maskSensitiveHeaders(meta)
	if redactor != nil {
		out = redactor.RedactMeta(sensitive, out)
	}
	return out
}

func serverInflightAttrs(svc, meth, protoName string) []telemetry.Attr {
	return []telemetry.Attr{
		{Key: "rpc.service", Value: svc},
		{Key: "rpc.method", Value: meth},
		{Key: "argos.protocol", Value: protoName},
	}
}

func serverMetricAttrs(svc, meth, statusStr, protoName string) []telemetry.Attr {
	return []telemetry.Attr{
		{Key: "rpc.service", Value: svc},
		{Key: "rpc.method", Value: meth},
		{Key: "rpc.status_code", Value: statusStr},
		{Key: "argos.protocol", Value: protoName},
	}
}

func clientMetricAttrs(svc, meth, statusStr, protoName, stageStr string) []telemetry.Attr {
	return []telemetry.Attr{
		{Key: "rpc.service", Value: svc},
		{Key: "rpc.method", Value: meth},
		{Key: "rpc.status_code", Value: statusStr},
		{Key: "argos.protocol", Value: protoName},
		{Key: "argos.stage", Value: stageStr},
	}
}

// ServerInterceptor returns a bidirectional telemetry Interceptor extracting upstream
// W3C TraceContext/Baggage, recording Server Spans & Metrics, and masking PII on logs.
// Per-request logs are emitted at Debug level with sensitive headers masked;
// request bodies are only included with WithRequestBodyLogging(true).
func ServerInterceptor(tp telemetry.Provider, redactor security.Redactor, opts ...InterceptorOption) pipeline.Interceptor {
	redactor = resolveRedactor(tp, redactor)
	if tp == nil {
		tp = telemetry.NoopProvider(nil)
	}
	var cfg interceptorConfig
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var meta map[string][]string
				if req != nil {
					meta = req.Meta
				}
				ctx = tp.Propagator().Extract(ctx, meta)

				svc, meth, protoName, _, _, sensitive := extractCallAttrs(ctx, req)
				fullMethod := spanOperationName(svc, meth)
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindServer,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				inflightAttrs := serverInflightAttrs(svc, meth, protoName)
				telemetry.RecordUpDown(spanCtx, tp.Meter(), "argos.server.inflight", 1, inflightAttrs...)
				defer telemetry.RecordUpDown(spanCtx, tp.Meter(), "argos.server.inflight", -1, inflightAttrs...)

				if lg := tp.Logger(); lg != nil && lg.Enabled(spanCtx, slog.LevelDebug) {
					attrs := []any{
						slog.String("service", svc),
						slog.String("method", meth),
						slog.String("protocol", protoName),
					}
					if len(meta) > 0 {
						attrs = append(attrs, slog.Any("meta", sanitizeMeta(meta, redactor, sensitive)))
					}
					if cfg.logBodies && req != nil && req.Body != nil {
						var loggedBody any = req.Body
						if redactor != nil {
							loggedBody = redactor.Redact(sensitive, req.Body)
						}
						attrs = append(attrs, slog.Any("body", loggedBody))
					}
					lg.DebugContext(spanCtx, "argos.server.request", attrs...)
				}

				resp, err := next(spanCtx, req)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				mAttrs := serverMetricAttrs(svc, meth, statusStr, protoName)
				telemetry.RecordCounter(spanCtx, tp.Meter(), "argos.server.requests", 1, mAttrs...)
				telemetry.RecordHistogram(spanCtx, tp.Meter(), "argos.server.duration_ms", elapsedMS, mAttrs...)

				var endErr error
				if err != nil {
					endErr = sanitizeErrorForSpan(err, redactor, sensitive)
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

				svc, meth, protoName, _, _, sensitive := extractCallAttrs(ctx, nil)
				fullMethod := spanOperationName(svc, meth)
				start := time.Now()
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindServer,
					telemetry.Attr{Key: "rpc.service", Value: svc},
					telemetry.Attr{Key: "rpc.method", Value: meth},
					telemetry.Attr{Key: "argos.protocol", Value: protoName},
				)

				inflightAttrs := serverInflightAttrs(svc, meth, protoName)
				telemetry.RecordUpDown(spanCtx, tp.Meter(), "argos.server.inflight", 1, inflightAttrs...)
				defer telemetry.RecordUpDown(spanCtx, tp.Meter(), "argos.server.inflight", -1, inflightAttrs...)

				if lg := tp.Logger(); lg != nil && lg.Enabled(spanCtx, slog.LevelDebug) {
					attrs := []any{
						slog.String("service", svc),
						slog.String("method", meth),
						slog.String("protocol", protoName),
					}
					if len(meta) > 0 {
						attrs = append(attrs, slog.Any("meta", sanitizeMeta(meta, redactor, sensitive)))
					}
					lg.DebugContext(spanCtx, "argos.server.request", attrs...)
				}

				if s != nil {
					s = pipeline.WithStreamContext(s, spanCtx)
				}
				err := next(spanCtx, s)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				mAttrs := serverMetricAttrs(svc, meth, statusStr, protoName)
				telemetry.RecordCounter(spanCtx, tp.Meter(), "argos.server.requests", 1, mAttrs...)
				telemetry.RecordHistogram(spanCtx, tp.Meter(), "argos.server.duration_ms", elapsedMS, mAttrs...)

				var endErr error
				if err != nil {
					endErr = sanitizeErrorForSpan(err, redactor, sensitive)
				}
				sp.End(endErr)
				return err
			}
		},
	}
}

// ClientInterceptor returns a bidirectional telemetry Interceptor starting Client Spans,
// injecting W3C traceparent/tracestate/baggage headers, scrubbing PII on Debug logs &
// span errors, and recording Client metrics with consistent attribute keys across Unary,
// Stream, and Retry-Attempt stages.
func ClientInterceptor(tp telemetry.Provider, redactor security.Redactor) pipeline.Interceptor {
	redactor = resolveRedactor(tp, redactor)
	if tp == nil {
		tp = telemetry.NoopProvider(nil)
	}
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				svc, meth, protoName, stageStr, attempt, sensitive := extractCallAttrs(ctx, req)
				if stageStr == "" {
					stageStr = string(pipeline.StageClientLogical)
				}
				fullMethod := spanOperationName(svc, meth)
				start := time.Now()
				spanAttrs := []telemetry.Attr{
					{Key: "rpc.service", Value: svc},
					{Key: "rpc.method", Value: meth},
					{Key: "argos.protocol", Value: protoName},
					{Key: "argos.stage", Value: stageStr},
				}
				if attempt > 0 {
					spanAttrs = append(spanAttrs, telemetry.Attr{Key: "rpc.attempt", Value: attempt})
				}
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindClient, spanAttrs...)

				outReq := req
				if req != nil {
					outReq = req.Clone()
				} else {
					outReq = &message.Envelope{}
				}
				outReq.Meta = message.EnsureMetadata(outReq.Meta)
				tp.Propagator().Inject(spanCtx, outReq.Meta)

				if lg := tp.Logger(); lg != nil && lg.Enabled(spanCtx, slog.LevelDebug) {
					attrs := []any{
						slog.String("service", svc),
						slog.String("method", meth),
						slog.String("protocol", protoName),
						slog.String("stage", stageStr),
					}
					if len(outReq.Meta) > 0 {
						attrs = append(attrs, slog.Any("meta", sanitizeMeta(outReq.Meta, redactor, sensitive)))
					}
					lg.DebugContext(spanCtx, "argos.client.request", attrs...)
				}

				resp, err := next(spanCtx, outReq)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				mAttrs := clientMetricAttrs(svc, meth, statusStr, protoName, stageStr)
				telemetry.RecordCounter(spanCtx, tp.Meter(), "argos.client.requests", 1, mAttrs...)
				telemetry.RecordHistogram(spanCtx, tp.Meter(), "argos.client.duration_ms", elapsedMS, mAttrs...)

				var endErr error
				if err != nil {
					endErr = sanitizeErrorForSpan(err, redactor, sensitive)
				}
				sp.End(endErr)
				return resp, err
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				svc, meth, protoName, stageStr, attempt, sensitive := extractCallAttrs(ctx, nil)
				if stageStr == "" {
					stageStr = string(pipeline.StageClientLogical)
				}
				fullMethod := spanOperationName(svc, meth)
				start := time.Now()
				spanAttrs := []telemetry.Attr{
					{Key: "rpc.service", Value: svc},
					{Key: "rpc.method", Value: meth},
					{Key: "argos.protocol", Value: protoName},
					{Key: "argos.stage", Value: stageStr},
				}
				if attempt > 0 {
					spanAttrs = append(spanAttrs, telemetry.Attr{Key: "rpc.attempt", Value: attempt})
				}
				spanCtx, sp := tp.Tracer().Start(ctx, fullMethod, telemetry.SpanKindClient, spanAttrs...)

				var meta map[string][]string
				if s != nil {
					meta = s.Meta()
					if meta != nil {
						tp.Propagator().Inject(spanCtx, meta)
					}
					s = pipeline.WithStreamContext(s, spanCtx)
				}

				if lg := tp.Logger(); lg != nil && lg.Enabled(spanCtx, slog.LevelDebug) {
					attrs := []any{
						slog.String("service", svc),
						slog.String("method", meth),
						slog.String("protocol", protoName),
						slog.String("stage", stageStr),
					}
					if len(meta) > 0 {
						attrs = append(attrs, slog.Any("meta", sanitizeMeta(meta, redactor, sensitive)))
					}
					lg.DebugContext(spanCtx, "argos.client.request", attrs...)
				}

				err := next(spanCtx, s)
				elapsedMS := float64(time.Since(start).Nanoseconds()) / 1e6
				statusStr := "ok"
				if err != nil {
					statusStr = errors.CodeOf(err).String()
				}
				mAttrs := clientMetricAttrs(svc, meth, statusStr, protoName, stageStr)
				telemetry.RecordCounter(spanCtx, tp.Meter(), "argos.client.requests", 1, mAttrs...)
				telemetry.RecordHistogram(spanCtx, tp.Meter(), "argos.client.duration_ms", elapsedMS, mAttrs...)

				var endErr error
				if err != nil {
					endErr = sanitizeErrorForSpan(err, redactor, sensitive)
				}
				sp.End(endErr)
				return err
			}
		},
	}
}

func spanOperationName(svc, meth string) string {
	if svc == "_unmatched" && meth == "_unmatched" {
		return "_unmatched"
	}
	return svc + "/" + meth
}

func extractCallAttrs(ctx context.Context, env *message.Envelope) (svc, meth, protoName, stageStr string, attempt int, sensitive []string) {
	if ci, ok := pipeline.CallInfoFromContext(ctx); ok {
		protoName = ci.Protocol
		stageStr = string(ci.Stage)
		attempt = ci.Attempt
		if ci.Operation == nil {
			return "_unmatched", "_unmatched", protoName, stageStr, attempt, nil
		}
		svc = ci.Service
		meth = ci.Method
		sensitive = ci.Operation.SensitiveFields
	}
	if env != nil {
		if svc == "" {
			svc = env.Service
		}
		if meth == "" {
			meth = env.Method
		}
	}
	return svc, meth, protoName, stageStr, attempt, sensitive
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
	return toOTelAttrsWithRedactor(attrs, nil)
}

func toOTelAttrsWithRedactor(attrs []telemetry.Attr, redactor security.Redactor) []attribute.KeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]attribute.KeyValue, 0, len(attrs))
	for _, a := range attrs {
		val := sanitizeAttrValue(a.Key, a.Value, redactor)
		switch v := val.(type) {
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

func sanitizeAttrValue(key string, val any, redactor security.Redactor) any {
	if redactor == nil {
		return val
	}
	lastKey := key
	if idx := strings.LastIndexByte(key, '.'); idx >= 0 && idx+1 < len(key) {
		lastKey = key[idx+1:]
	}
	if isSensitiveHeader(key) || isSensitiveHeader(lastKey) {
		return headerMask
	}
	if sv, ok := val.(string); ok {
		if m := redactor.RedactMeta(nil, map[string][]string{key: {sv}}); len(m[key]) > 0 && m[key][0] != sv {
			return m[key][0]
		}
		if lastKey != key {
			if m := redactor.RedactMeta(nil, map[string][]string{lastKey: {sv}}); len(m[lastKey]) > 0 && m[lastKey][0] != sv {
				return m[lastKey][0]
			}
		}
		if len(sv) > 0 && (sv[0] == '{' || sv[0] == '[') {
			if scrubbed, ok := redactor.Redact(nil, []byte(sv)).([]byte); ok {
				return string(scrubbed)
			}
		}
		return sv
	}
	if m, ok := redactor.Redact(nil, map[string]any{lastKey: val}).(map[string]any); ok {
		if v, exists := m[lastKey]; exists {
			return v
		}
	}
	return redactor.Redact(nil, val)
}
