package otelplugin_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/plugin/codec/binary"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	"github.com/argos-io/argos/plugin/security/redact"
	otelplugin "github.com/argos-io/argos/plugin/telemetry/otel"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type checkoutReq struct {
	OrgID     string `json:"org_id"`
	CardToken string `json:"card_token"`
}

type checkoutResp struct {
	Receipt string `json:"receipt"`
}

type chargeReq struct {
	OrgID string `json:"org_id"`
}

type chargeResp struct {
	Charged string `json:"charged"`
}

func TestTwoHopCrossProtocolTraceMetricsAndPIIRedaction(t *testing.T) {
	t.Parallel()

	spanExp := tracetest.NewInMemoryExporter()
	metricReader := sdkmetric.NewManualReader()
	var logBuf syncBuffer
	jsonLog := slog.New(telemetry.WrapSlogHandler(
		redact.WrapSlogHandler(slog.NewJSONHandler(&logBuf, nil), "card_token", "authorization"),
	))
	red := redact.NewRedactor("card_token")

	tp := otelplugin.NewProvider(otelplugin.Options{
		ServiceName:    "argos-otel-test",
		ServiceVersion: "0.1.0",
		SpanProcessor:  sdktrace.NewSimpleSpanProcessor(spanExp),
		MetricReader:   metricReader,
		Logger:         jsonLog,
		Redactor:       red,
	})
	defer tp.Shutdown(context.Background())

	// Hop 2: Backend Server speaking Custom Binary RPC over TCP
	tcpSt, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("tcp Listen failed: %v", err)
	}
	backendSrv := server.New(
		server.WithTransports(tcpSt),
		server.WithProtocols(binary.NewProtocol()),
		server.WithInterceptors(otelplugin.ServerInterceptor(tp, red)),
	)
	chargeOp := &contract.Operation{
		Service: "backend.v1.Ledger",
		Name:    "Charge",
		Pattern: contract.PatternUnary,
	}
	if err := server.RegisterTypedUnary(backendSrv, chargeOp, func(_ context.Context, req *chargeReq) (*chargeResp, error) {
		return &chargeResp{Charged: "charged:" + req.OrgID}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary backend failed: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	backendDone := make(chan error, 1)
	go func() { backendDone <- backendSrv.Serve(ctx) }()
	defer func() {
		_ = backendSrv.Drain(context.Background())
		<-backendDone
	}()

	tcpCT := tcptransport.NewClientTransport("tcp")
	defer tcpCT.Close(t.Context())
	hop2Cli := client.New(
		client.WithTarget(tcpSt.Addr()),
		client.WithTransport(tcpCT),
		client.WithProtocol(binary.NewProtocol()),
		client.WithContracts(backendSrv.Contracts()),
		client.WithSelector(&naming.Selector{}),
		client.WithLogicalInterceptors(otelplugin.ClientInterceptor(tp, red)),
	)

	// Hop 1: Gateway Server speaking HTTP/REST (httpjson) over HTTP, calling Hop 2
	httpSt, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("http Listen failed: %v", err)
	}
	gatewaySrv := server.New(
		server.WithTransports(httpSt),
		server.WithProtocols(httpjson.NewProtocol()),
		server.WithInterceptors(otelplugin.ServerInterceptor(tp, red)),
	)
	checkoutOp := &contract.Operation{
		Service:         "gateway.v1.Pay",
		Name:            "Checkout",
		Pattern:         contract.PatternUnary,
		SensitiveFields: []string{"card_token"},
	}
	if err := server.RegisterTypedUnary(gatewaySrv, checkoutOp, func(reqCtx context.Context, req *checkoutReq) (*checkoutResp, error) {
		tp.Logger().InfoContext(reqCtx, "gateway_checkout",
			slog.String("org_id", req.OrgID),
			slog.String("card_token", req.CardToken),
		)
		chRes, err := client.Call[chargeReq, chargeResp](reqCtx, hop2Cli, chargeOp.Service, chargeOp.Name, &chargeReq{OrgID: req.OrgID})
		if err != nil {
			return nil, err
		}
		return &checkoutResp{Receipt: chRes.Charged}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary gateway failed: %v", err)
	}

	gatewayDone := make(chan error, 1)
	go func() { gatewayDone <- gatewaySrv.Serve(ctx) }()
	defer func() {
		_ = gatewaySrv.Drain(context.Background())
		<-gatewayDone
	}()

	httpCT := httptransport.NewClientTransport()
	defer httpCT.Close(t.Context())
	hop1Cli := client.New(
		client.WithTarget(httpSt.Addr()),
		client.WithTransport(httpCT),
		client.WithProtocol(httpjson.NewProtocol()),
		client.WithContracts(gatewaySrv.Contracts()),
		client.WithSelector(&naming.Selector{}),
		client.WithLogicalInterceptors(otelplugin.ClientInterceptor(tp, red)),
	)

	// Execute 2-hop cross-protocol request with sensitive fields + auth header
	resp, err := client.Call[checkoutReq, checkoutResp](
		ctx, hop1Cli, checkoutOp.Service, checkoutOp.Name,
		&checkoutReq{OrgID: "acme", CardToken: "tok_secret_9999"},
		client.WithMeta(message.Metadata{"authorization": []string{"Bearer super_secret_token"}}),
	)
	if err != nil {
		t.Fatalf("2-hop Checkout call failed: %v", err)
	}
	if resp.Receipt != "charged:acme" {
		t.Fatalf("unexpected receipt: %+v", resp)
	}

	if err := tp.Flush(ctx); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	// 1. Verify all 4 spans share ONE non-zero TraceID with intact parent-child lineage
	spans := spanExp.GetSpans()
	if len(spans) != 4 {
		t.Fatalf("expected exactly 4 spans (Hop1Cli, Hop1Srv, Hop2Cli, Hop2Srv), got %d", len(spans))
	}

	byKey := make(map[string]tracetest.SpanStub, 4)
	traceID := spans[0].SpanContext.TraceID().String()
	if !spans[0].SpanContext.TraceID().IsValid() {
		t.Fatalf("expected valid non-zero TraceID")
	}
	for _, sp := range spans {
		if gotTID := sp.SpanContext.TraceID().String(); gotTID != traceID {
			t.Fatalf("broken TraceID across hops: got %s want %s (span=%s)", gotTID, traceID, sp.Name)
		}
		for _, a := range sp.Attributes {
			s := a.Value.Emit()
			if strings.Contains(s, "tok_secret_9999") || strings.Contains(s, "super_secret_token") {
				t.Fatalf("PII secret leaked into span attribute %s=%s", a.Key, s)
			}
		}
		byKey[sp.Name+"|"+sp.SpanKind.String()] = sp
	}

	h1Cli := byKey["gateway.v1.Pay/Checkout|client"]
	h1Srv := byKey["gateway.v1.Pay/Checkout|server"]
	h2Cli := byKey["backend.v1.Ledger/Charge|client"]
	h2Srv := byKey["backend.v1.Ledger/Charge|server"]

	if h1Srv.Parent.SpanID() != h1Cli.SpanContext.SpanID() {
		t.Fatalf("Hop1 Server parent mismatch: parent=%s want=%s", h1Srv.Parent.SpanID(), h1Cli.SpanContext.SpanID())
	}
	if h2Cli.Parent.SpanID() != h1Srv.SpanContext.SpanID() {
		t.Fatalf("Hop2 Client parent mismatch: parent=%s want=%s", h2Cli.Parent.SpanID(), h1Srv.SpanContext.SpanID())
	}
	if h2Srv.Parent.SpanID() != h2Cli.SpanContext.SpanID() {
		t.Fatalf("Hop2 Server parent mismatch: parent=%s want=%s", h2Srv.Parent.SpanID(), h2Cli.SpanContext.SpanID())
	}

	// 2. Verify OTel metrics recorded
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(ctx, &rm); err != nil {
		t.Fatalf("ManualReader.Collect failed: %v", err)
	}
	metricNames := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metricNames[m.Name] = true
		}
	}
	for _, wantMetric := range []string{"argos.server.requests", "argos.client.requests", "argos.server.duration_ms"} {
		if !metricNames[wantMetric] {
			t.Fatalf("expected metric %q recorded, got %+v", wantMetric, metricNames)
		}
	}

	// 3. Verify structured JSON slog logs carry matching trace_id + mask and zero PII leakage
	logs := logBuf.String()
	if !strings.Contains(logs, `"trace_id":"`+traceID+`"`) {
		t.Fatalf("expected trace_id %q in JSON logs, got:\n%s", traceID, logs)
	}
	if !strings.Contains(logs, redact.Mask) {
		t.Fatalf("expected %q in redacted logs, got:\n%s", redact.Mask, logs)
	}
	for _, forbidden := range []string{"tok_secret_9999", "super_secret_token"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("secret %q leaked into slog output:\n%s", forbidden, logs)
		}
	}
}

type fakeStream struct {
	ctx  context.Context
	meta message.Metadata
}

func (f *fakeStream) Context() context.Context       { return f.ctx }
func (f *fakeStream) Meta() message.Metadata         { return f.meta }
func (f *fakeStream) Session() message.SessionView   { return nil }
func (f *fakeStream) Send(*message.Envelope) error   { return nil }
func (f *fakeStream) Recv() (*message.Envelope, error) { return nil, nil }
func (f *fakeStream) CloseSend() error               { return nil }

func attrKeysOfSet(set attribute.Set) []string {
	kv := set.ToSlice()
	keys := make([]string, len(kv))
	for i, a := range kv {
		keys[i] = string(a.Key)
	}
	slices.Sort(keys)
	return keys
}

func TestProviderIdempotentShutdownRedactorWiringAndConsistentMetricKeys(t *testing.T) {
	t.Parallel()

	spanExp := tracetest.NewInMemoryExporter()
	metricReader := sdkmetric.NewManualReader()
	var logBuf syncBuffer
	debugLogger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	red := redact.NewRedactor("card_token", "x-tenant-pin")

	tp := otelplugin.NewProvider(otelplugin.Options{
		ServiceName:   "otel-hardening-svc",
		SpanProcessor: sdktrace.NewSimpleSpanProcessor(spanExp),
		MetricReader:  metricReader,
		Logger:        debugLogger,
		Redactor:      red,
	})

	// 1. Options.Redactor scrubs span attributes and strips error Cause before RecordError.
	_, directSpan := tp.Tracer().Start(t.Context(), "direct.op", telemetry.SpanKindInternal,
		telemetry.Attr{Key: "payload.card_token", Value: "card_secret_111"},
		telemetry.Attr{Key: "safe_attr", Value: "ok_val"},
	)
	directSpan.SetAttributes(telemetry.Attr{Key: "authorization", Value: "Bearer secret_bearer_222"})
	leakingErr := errors.Wrap(errors.CodeInternal, "db query failed",
		fmt.Errorf("dial postgres://admin:db_pw_333@10.0.0.5:5432/prod")).
		WithDetails(errors.Detail{Type: "debug", Debug: map[string]any{"card_token": "card_secret_444"}})
	directSpan.End(leakingErr)

	// 2. ServerInterceptor & ClientInterceptor inherit Options.Redactor when redactor arg is nil,
	// apply RedactMeta even when len(sensitiveFields) == 0, and use consistent metric attribute keys
	// across Unary, Stream, and Retry-Attempt stages.
	srvInt := otelplugin.ServerInterceptor(tp, nil)
	cliInt := otelplugin.ClientInterceptor(tp, nil)

	srvCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
		Stage:    pipeline.StageServer,
		Protocol: "httpjson",
		Service:  "pay.v1.Billing",
		Method:   "Charge",
	})
	_, _ = srvInt.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, leakingErr
	})(srvCtx, &message.Envelope{
		Meta: message.Metadata{"x-tenant-pin": {"pin_secret_555"}, "x-public": {"pub_ok"}},
	})
	_ = srvInt.WrapStream(func(context.Context, pipeline.Stream) error {
		return nil
	})(srvCtx, &fakeStream{
		ctx:  srvCtx,
		meta: message.Metadata{"x-tenant-pin": {"pin_secret_666"}},
	})

	cliLogicalCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
		Stage:    pipeline.StageClientLogical,
		Protocol: "httpjson",
		Service:  "pay.v1.Billing",
		Method:   "Charge",
	})
	cliAttemptCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
		Stage:    pipeline.StageClientAttempt,
		Protocol: "httpjson",
		Service:  "pay.v1.Billing",
		Method:   "Charge",
		Attempt:  2,
	})
	_, _ = cliInt.WrapUnary(func(_ context.Context, r *message.Envelope) (*message.Envelope, error) {
		// Wire metadata must NOT be mutated in-place (auth/custom headers still delivered downstream).
		if r.Meta.Get("x-tenant-pin") != "pin_secret_777" {
			t.Errorf("ClientInterceptor must not overwrite wire metadata, got %q", r.Meta.Get("x-tenant-pin"))
		}
		return &message.Envelope{}, nil
	})(cliLogicalCtx, &message.Envelope{
		Meta: message.Metadata{"x-tenant-pin": {"pin_secret_777"}},
	})
	_, _ = cliInt.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return nil, errors.New(errors.CodeUnavailable, "retryable").WithRetryable(true)
	})(cliAttemptCtx, &message.Envelope{
		Meta: message.Metadata{"x-tenant-pin": {"pin_secret_888"}},
	})
	_ = cliInt.WrapStream(func(context.Context, pipeline.Stream) error {
		return nil
	})(cliLogicalCtx, &fakeStream{
		ctx:  cliLogicalCtx,
		meta: message.Metadata{"x-tenant-pin": {"pin_secret_999"}},
	})

	// Verify zero secrets in spans or span exception events.
	for _, sp := range spanExp.GetSpans() {
		for _, a := range sp.Attributes {
			val := a.Value.Emit()
			for _, secret := range []string{"card_secret_111", "secret_bearer_222", "db_pw_333", "card_secret_444"} {
				if strings.Contains(val, secret) {
					t.Fatalf("secret %q leaked in span %s attr %s=%s", secret, sp.Name, a.Key, val)
				}
			}
		}
		for _, ev := range sp.Events {
			for _, a := range ev.Attributes {
				val := a.Value.Emit()
				for _, secret := range []string{"db_pw_333", "postgres://", "card_secret_444"} {
					if strings.Contains(val, secret) {
						t.Fatalf("internal Cause/secret %q leaked in span %s event %s attr %s=%s", secret, sp.Name, ev.Name, a.Key, val)
					}
				}
			}
		}
	}

	// Verify zero secrets in Debug logs across both ServerInterceptor & ClientInterceptor (Unary & Stream).
	logs := logBuf.String()
	for _, secret := range []string{"pin_secret_555", "pin_secret_666", "pin_secret_777", "pin_secret_888", "pin_secret_999"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("custom sensitive metadata %q leaked into Debug logs:\n%s", secret, logs)
		}
	}
	if !strings.Contains(logs, "argos.client.request") || !strings.Contains(logs, "argos.server.request") {
		t.Fatalf("expected both client and server debug request logs, got:\n%s", logs)
	}

	// 3. Verify every data point within each metric instrument uses the exact same attribute key set.
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	wantMetricKeys := map[string][]string{
		"argos.server.inflight":    {"argos.protocol", "rpc.method", "rpc.service"},
		"argos.server.requests":    {"argos.protocol", "rpc.method", "rpc.service", "rpc.status_code"},
		"argos.server.duration_ms": {"argos.protocol", "rpc.method", "rpc.service", "rpc.status_code"},
		"argos.client.requests":    {"argos.protocol", "argos.stage", "rpc.method", "rpc.service", "rpc.status_code"},
		"argos.client.duration_ms": {"argos.protocol", "argos.stage", "rpc.method", "rpc.service", "rpc.status_code"},
	}
	seenMetrics := make(map[string]int)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			wantKeys, ok := wantMetricKeys[m.Name]
			if !ok {
				continue
			}
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					seenMetrics[m.Name]++
					if got := attrKeysOfSet(dp.Attributes); !slices.Equal(got, wantKeys) {
						t.Fatalf("metric %s inconsistent keys: got %v want %v", m.Name, got, wantKeys)
					}
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					seenMetrics[m.Name]++
					if got := attrKeysOfSet(dp.Attributes); !slices.Equal(got, wantKeys) {
						t.Fatalf("metric %s inconsistent keys: got %v want %v", m.Name, got, wantKeys)
					}
				}
			}
		}
	}
	for name := range wantMetricKeys {
		if seenMetrics[name] == 0 {
			t.Fatalf("expected data points recorded for metric %s", name)
		}
	}

	// 4. Verify Shutdown is idempotent and Flush after Shutdown is a clean no-op.
	if err := tp.Shutdown(t.Context()); err != nil {
		t.Fatalf("first Shutdown failed: %v", err)
	}
	if err := tp.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown must be idempotent nil, got %v", err)
	}
	if err := tp.Flush(t.Context()); err != nil {
		t.Fatalf("Flush after Shutdown must be clean no-op nil, got %v", err)
	}
}

type recordingContextMeter struct {
	mu      sync.Mutex
	counter int
	hist    int
	upDown  int
	sawSpan bool
}

func (m *recordingContextMeter) Counter(string, int64, ...telemetry.Attr) {}
func (m *recordingContextMeter) Histogram(string, float64, ...telemetry.Attr) {}
func (m *recordingContextMeter) UpDown(string, int64, ...telemetry.Attr) {}

func (m *recordingContextMeter) CounterContext(ctx context.Context, _ string, _ int64, _ ...telemetry.Attr) {
	m.mu.Lock()
	m.counter++
	if _, ok := telemetry.SpanContextFromContext(ctx); ok {
		m.sawSpan = true
	}
	m.mu.Unlock()
}

func (m *recordingContextMeter) HistogramContext(ctx context.Context, _ string, _ float64, _ ...telemetry.Attr) {
	m.mu.Lock()
	m.hist++
	if _, ok := telemetry.SpanContextFromContext(ctx); ok {
		m.sawSpan = true
	}
	m.mu.Unlock()
}

func (m *recordingContextMeter) UpDownContext(ctx context.Context, _ string, _ int64, _ ...telemetry.Attr) {
	m.mu.Lock()
	m.upDown++
	if _, ok := telemetry.SpanContextFromContext(ctx); ok {
		m.sawSpan = true
	}
	m.mu.Unlock()
}

type ctxMeterProvider struct {
	base  telemetry.Provider
	meter *recordingContextMeter
}

func (p *ctxMeterProvider) Tracer() telemetry.Tracer         { return p.base.Tracer() }
func (p *ctxMeterProvider) Meter() telemetry.Meter           { return p.meter }
func (p *ctxMeterProvider) Propagator() telemetry.Propagator { return p.base.Propagator() }
func (p *ctxMeterProvider) Logger() *slog.Logger             { return p.base.Logger() }
func (p *ctxMeterProvider) Flush(ctx context.Context) error  { return p.base.Flush(ctx) }
func (p *ctxMeterProvider) Shutdown(ctx context.Context) error { return p.base.Shutdown(ctx) }

func TestOTelContextMeterAndUnmatchedNormalization(t *testing.T) {
	t.Parallel()

	spanExp := tracetest.NewInMemoryExporter()
	metricReader := sdkmetric.NewManualReader()
	tp := otelplugin.NewProvider(otelplugin.Options{
		ServiceName:   "ctx-meter-svc",
		SpanProcessor: sdktrace.NewSimpleSpanProcessor(spanExp),
		MetricReader:  metricReader,
	})
	defer func() { _ = tp.Shutdown(context.Background()) }()

	// Real otelMeter must implement telemetry.ContextMeter.
	if _, ok := tp.Meter().(telemetry.ContextMeter); !ok {
		t.Fatalf("expected otel provider Meter() to implement telemetry.ContextMeter, got %T", tp.Meter())
	}

	// Interceptors must forward active span context via Record* helpers.
	cm := &recordingContextMeter{}
	wrapTP := &ctxMeterProvider{base: tp, meter: cm}
	unmatchedCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
		Stage:    pipeline.StageServer,
		Protocol: "httpjson",
		Service:  "random-scanner-svc",
		Method:   "/etc/passwd",
	})
	_, _ = otelplugin.ServerInterceptor(wrapTP, nil).WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})(unmatchedCtx, &message.Envelope{})

	if cm.counter != 1 || cm.hist != 1 || cm.upDown != 2 || !cm.sawSpan {
		t.Fatalf("expected ContextMeter called with active span ctx: %+v", cm)
	}
	spans := spanExp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "_unmatched" {
		t.Fatalf("expected span name normalized to _unmatched, got %+v", spans)
	}
}

