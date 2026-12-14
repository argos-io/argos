package bench_test

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	protocodec "github.com/argos-io/argos/plugin/codec/proto"
	"github.com/argos-io/argos/plugin/std/codec/binary"
	"github.com/argos-io/argos/plugin/std/codec/cloudevents"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/std/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

// benchOrderRequest mirrors `argos gen` zero-reflection ParamBinder + Validator output.
type benchOrderRequest struct {
	OrderID string `json:"order_id"`
	Limit   int64  `json:"limit"`
	Filter  string `json:"filter"`
	DryRun  bool   `json:"dry_run"`
}

var _ codec.ParamBinder = (*benchOrderRequest)(nil)

func (r *benchOrderRequest) BindParam(_ contract.ParamSource, name string, values []string) error {
	if r == nil || len(values) == 0 {
		return nil
	}
	switch {
	case strings.EqualFold(name, "order_id"):
		r.OrderID = values[0]
	case strings.EqualFold(name, "limit"):
		v, err := strconv.ParseInt(values[0], 10, 64)
		if err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "invalid limit", err)
		}
		r.Limit = v
	case strings.EqualFold(name, "filter"):
		r.Filter = values[0]
	case strings.EqualFold(name, "dry_run"):
		v, err := strconv.ParseBool(values[0])
		if err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "invalid dry_run", err)
		}
		r.DryRun = v
	}
	return nil
}

func (r *benchOrderRequest) Validate() error {
	if r == nil || r.OrderID == "" {
		return errors.New(errors.CodeInvalidArgument, "order_id is required")
	}
	if r.Limit <= 0 || r.Limit > 1000 {
		return errors.New(errors.CodeInvalidArgument, "limit out of bounds")
	}
	return nil
}

type benchEchoReq struct {
	Message string `json:"message"`
}

type benchEchoResp struct {
	Message string `json:"message"`
}

func BenchmarkZeroReflectParamBinderAndValidator(b *testing.B) {
	idVals := []string{"ord-99210"}
	limitVals := []string{"50"}
	filterVals := []string{"status:open"}
	dryVals := []string{"true"}

	var req benchOrderRequest
	b.ReportAllocs()
	for b.Loop() {
		req = benchOrderRequest{}
		if err := req.BindParam(contract.ParamPath, "order_id", idVals); err != nil {
			b.Fatal(err)
		}
		if err := req.BindParam(contract.ParamQuery, "limit", limitVals); err != nil {
			b.Fatal(err)
		}
		if err := req.BindParam(contract.ParamQuery, "filter", filterVals); err != nil {
			b.Fatal(err)
		}
		if err := req.BindParam(contract.ParamHeader, "dry_run", dryVals); err != nil {
			b.Fatal(err)
		}
		if err := req.Validate(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFilterChainDispatch(b *testing.B) {
	noopIC := pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				return next(ctx, req)
			}
		},
	}

	chain := pipeline.NewFilterChain(
		pipeline.FilterSpec{
			Name:        "f-recovery",
			Priority:    pipeline.PriorityRecovery,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Interceptor: noopIC,
		},
		pipeline.FilterSpec{
			Name:        "f-orders-auth",
			Priority:    pipeline.PriorityAuthZ,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Match:       pipeline.Matcher{Services: []string{"orders.v1.*"}},
			Interceptor: noopIC,
		},
		pipeline.FilterSpec{
			Name:        "f-other-service-skip",
			Priority:    pipeline.PriorityRateLimit,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Match:       pipeline.Matcher{Services: []string{"billing.v1.*"}},
			Interceptor: noopIC,
		},
		pipeline.FilterSpec{
			Name:        "f-client-skip",
			Priority:    pipeline.PriorityRetry,
			Stages:      []pipeline.Stage{pipeline.StageClientLogical},
			Interceptor: noopIC,
		},
		pipeline.FilterSpec{
			Name:        "f-validate",
			Priority:    pipeline.PriorityValidate,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Match:       pipeline.Matcher{Patterns: []string{"unary"}},
			Interceptor: noopIC,
		},
	)

	info := pipeline.CallInfo{
		Stage:    pipeline.StageServer,
		Protocol: "connect",
		Service:  "orders.v1.OrderService",
		Method:   "GetOrder",
		Pattern:  message.PatternUnary,
	}
	req := &message.Envelope{
		Service: "orders.v1.OrderService",
		Method:  "GetOrder",
		Pattern: message.PatternUnary,
	}
	respOK := &message.Envelope{Service: req.Service, Method: req.Method}
	base := func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
		return respOK, nil
	}
	ctx := b.Context()

	// Prime the FilterChain snapshot match cache once before measuring steady-state dispatch.
	if _, err := chain.WrapUnary(info, base)(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := chain.WrapUnary(info, base)(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnvelope5Framing(b *testing.B) {
	f := envelope5.Framer{}
	pkt := &transport.Packet{
		Flags:   0,
		Payload: bytes.Repeat([]byte("A"), 256),
	}
	var buf bytes.Buffer
	buf.Grow(320)

	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		if err := f.WritePacket(&buf, pkt, transport.DefaultMaxSendMsgSize); err != nil {
			b.Fatal(err)
		}
		got, err := f.ReadPacket(&buf, transport.DefaultMaxRecvMsgSize)
		if err != nil {
			b.Fatal(err)
		}
		if len(got.Payload) != 256 {
			b.Fatalf("unexpected payload len %d", len(got.Payload))
		}
	}
}

func BenchmarkBinaryTCPLoopback(b *testing.B) {
	trSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	srv := server.New(
		server.WithTransports(trSrv),
		server.WithProtocols(binary.NewProtocol()),
	)
	op := &contract.Operation{
		Service: "bench.v1.EchoService",
		Name:    "Echo",
		Pattern: contract.PatternUnary,
	}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *benchEchoReq) (*benchEchoResp, error) {
		return &benchEchoResp{Message: req.Message}, nil
	}); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	muxTr := binary.NewMuxClientTransport(tcptransport.NewClientTransport("tcp"))
	cli := client.New(
		client.WithTarget(trSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
	)
	b.Cleanup(func() {
		_ = muxTr.Close(context.Background())
		cancel()
		drainCtx, dCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer dCancel()
		_ = srv.Drain(drainCtx)
		<-serveErr
	})

	req := &benchEchoReq{Message: "hello-argos-binary"}
	if resp, err := client.Call[benchEchoReq, benchEchoResp](ctx, cli, op.Service, op.Name, req); err != nil || resp.Message != req.Message {
		b.Fatalf("warmup failed: resp=%+v err=%v", resp, err)
	}

	b.ReportAllocs()
	for b.Loop() {
		resp, err := client.Call[benchEchoReq, benchEchoResp](ctx, cli, op.Service, op.Name, req)
		if err != nil {
			b.Fatal(err)
		}
		if resp.Message != req.Message {
			b.Fatalf("unexpected response %q", resp.Message)
		}
	}
}

func BenchmarkNativeGRPCUnaryLoopback(b *testing.B) {
	httpSrv, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
	if err != nil {
		b.Fatal(err)
	}
	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(protocodec.NewGRPCProtocol()),
	)
	op := &contract.Operation{
		Service: "bench.v1.ProtoEchoService",
		Name:    "Echo",
		Pattern: contract.PatternUnary,
	}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		return wrapperspb.String(req.GetValue()), nil
	}); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	cliTr := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	cli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(cliTr),
		client.WithProtocol(protocodec.NewGRPCProtocol()),
	)
	b.Cleanup(func() {
		_ = cliTr.Close(context.Background())
		cancel()
		drainCtx, dCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer dCancel()
		_ = srv.Drain(drainCtx)
		<-serveErr
	})

	req := wrapperspb.String("hello-argos-grpc")
	if resp, err := client.Call[wrapperspb.StringValue, wrapperspb.StringValue](ctx, cli, op.Service, op.Name, req); err != nil || resp.GetValue() != req.GetValue() {
		b.Fatalf("warmup failed: resp=%v err=%v", resp, err)
	}

	b.ReportAllocs()
	for b.Loop() {
		resp, err := client.Call[wrapperspb.StringValue, wrapperspb.StringValue](ctx, cli, op.Service, op.Name, req)
		if err != nil {
			b.Fatal(err)
		}
		if resp.GetValue() != req.GetValue() {
			b.Fatalf("unexpected response %q", resp.GetValue())
		}
	}
}

func BenchmarkNativeConnectUnaryLoopback(b *testing.B) {
	httpSrv, err := httptransport.Listen("127.0.0.1:0", httptransport.WithProtocols(true, true, true))
	if err != nil {
		b.Fatal(err)
	}
	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(protocodec.NewConnectProtocol()),
	)
	op := &contract.Operation{
		Service: "bench.v1.ConnectEchoService",
		Name:    "Echo",
		Pattern: contract.PatternUnary,
	}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		return wrapperspb.String(req.GetValue()), nil
	}); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	cliTr := httptransport.NewClientTransport()
	cli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(cliTr),
		client.WithProtocol(protocodec.NewConnectProtocol()),
	)
	b.Cleanup(func() {
		_ = cliTr.Close(context.Background())
		cancel()
		drainCtx, dCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer dCancel()
		_ = srv.Drain(drainCtx)
		<-serveErr
	})

	req := wrapperspb.String("hello-argos-connect")
	if resp, err := client.Call[wrapperspb.StringValue, wrapperspb.StringValue](ctx, cli, op.Service, op.Name, req); err != nil || resp.GetValue() != req.GetValue() {
		b.Fatalf("warmup failed: resp=%v err=%v", resp, err)
	}

	b.ReportAllocs()
	for b.Loop() {
		resp, err := client.Call[wrapperspb.StringValue, wrapperspb.StringValue](ctx, cli, op.Service, op.Name, req)
		if err != nil {
			b.Fatal(err)
		}
		if resp.GetValue() != req.GetValue() {
			b.Fatalf("unexpected response %q", resp.GetValue())
		}
	}
}

func BenchmarkCloudEventsMemBusThroughput(b *testing.B) {
	broker := argostest.NewMemBusBroker()
	ceProto := cloudevents.NewProtocol("urn:argos:bench", nil)
	srv := server.New(
		server.WithTransports(broker),
		server.WithProtocols(ceProto),
	)

	ackCh := make(chan struct{}, 1)
	oneWayOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "bench.Events",
			Name:    "Ping",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(benchEchoReq) },
	}
	if err := srv.RegisterUnary(oneWayOp, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if req.Delivery != nil {
			_ = req.Delivery.Ack(ctx)
		}
		ackCh <- struct{}{}
		return nil, nil
	}); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(b.Context())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	if err := broker.WaitSubscriber(ctx, "*"); err != nil {
		b.Fatalf("WaitSubscriber failed: %v", err)
	}
	pub, err := broker.OpenPacketStream(ctx, transport.Target{Address: "bench.ping"}, transport.StreamHead{Path: "bench.ping"})
	if err != nil {
		b.Fatal(err)
	}
	pkt, err := ceProto.Codec().EncodeRequest(ctx, &message.Envelope{
		Service: "bench.Events",
		Method:  "Ping",
		Pattern: message.PatternOneWay,
		Body:    &benchEchoReq{Message: "ce-bench"},
	}, oneWayOp, ceProto.CodecRegistry())
	if err != nil {
		b.Fatal(err)
	}

	b.Cleanup(func() {
		_ = pub.Close()
		cancel()
		_ = broker.Close(context.Background())
		drainCtx, dCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer dCancel()
		_ = srv.Drain(drainCtx)
		<-serveErr
	})

	b.ReportAllocs()
	for b.Loop() {
		if err := pub.WritePacket(ctx, pkt); err != nil {
			b.Fatal(err)
		}
		<-ackCh
	}
}
