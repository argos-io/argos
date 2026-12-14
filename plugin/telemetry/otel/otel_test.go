package otelplugin_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/plugin/std/codec/binary"
	"github.com/argos-io/argos/plugin/std/codec/httpjson"
	"github.com/argos-io/argos/plugin/std/security/redact"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/std/transport/tcp"
	otelplugin "github.com/argos-io/argos/plugin/telemetry/otel"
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
