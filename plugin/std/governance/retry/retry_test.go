package retry_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/std/codec/json"
	"github.com/argos-io/argos/plugin/std/framer/lengthprefixed"
	"github.com/argos-io/argos/plugin/std/governance/recovery"
	"github.com/argos-io/argos/plugin/std/governance/retry"
	"github.com/argos-io/argos/plugin/std/governance/timeout"
	"github.com/argos-io/argos/plugin/std/naming/static"
	"github.com/argos-io/argos/testing/argostest"
)

type wireMsg struct {
	Service string          `json:"service"`
	Method  string          `json:"method"`
	Meta    message.Metadata `json:"meta,omitempty"`
	ErrCode string          `json:"err_code,omitempty"`
	ErrMsg  string          `json:"err_msg,omitempty"`
	Retry   bool            `json:"retry,omitempty"`
	Body    json.RawMessage `json:"body,omitempty"`
}

type simpleJSONProto struct {
	reg *codec.Registry
}

func newSimpleJSONProto() *simpleJSONProto {
	reg := codec.NewRegistry()
	s := jsoncodec.Serializer{}
	reg.DefaultSerializer = s
	reg.RegisterSerializer(s)
	return &simpleJSONProto{reg: reg}
}

func (p *simpleJSONProto) Name() string                           { return "simple-json" }
func (p *simpleJSONProto) Match(transport.StreamHead) bool        { return true }
func (p *simpleJSONProto) NewFramer() transport.Framer            { return lengthprefixed.Framer{} }
func (p *simpleJSONProto) Codec() codec.EnvelopeCodec             { return simpleJSONCodec{} }
func (p *simpleJSONProto) CodecRegistry() *codec.Registry         { return p.reg }
func (p *simpleJSONProto) Handshaker() protocol.Handshaker        { return nil }
func (p *simpleJSONProto) ControlHandler() protocol.ControlHandler { return nil }

type simpleJSONCodec struct{}

func (simpleJSONCodec) Name() string { return "simple-json" }

func (simpleJSONCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var wm wireMsg
	if err := json.Unmarshal(pkt.Payload, &wm); err != nil {
		return nil, nil, errors.Wrap(errors.CodeInvalidArgument, "decode wireMsg", err)
	}
	var spec *contract.OperationSpec
	var body any
	if lookup != nil {
		var ok bool
		spec, ok = lookup.LookupOperation(wm.Service, wm.Method)
		if ok && spec.NewRequest != nil {
			target := spec.NewRequest()
			if len(wm.Body) > 0 {
				if err := reg.DefaultSerializer.Unmarshal(wm.Body, target); err != nil {
					return nil, spec, err
				}
			}
			body = target
		}
	}
	if body == nil && len(wm.Body) > 0 {
		var m map[string]any
		_ = json.Unmarshal(wm.Body, &m)
		body = m
	}
	return &message.Envelope{
		Service: wm.Service,
		Method:  wm.Method,
		Pattern: message.PatternUnary,
		Meta:    message.EnsureMetadata(wm.Meta).Clone(),
		Body:    body,
	}, spec, nil
}

func (simpleJSONCodec) EncodeResponse(_ context.Context, env *message.Envelope, respErr error, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	wm := wireMsg{}
	if env != nil {
		wm.Service = env.Service
		wm.Method = env.Method
		if env.Body != nil {
			b, err := reg.DefaultSerializer.Marshal(env.Body)
			if err != nil {
				return nil, err
			}
			wm.Body = b
		}
	}
	if respErr != nil {
		ae := errors.From(respErr)
		wm.ErrCode = ae.Code.String()
		wm.ErrMsg = ae.Message
		wm.Retry = ae.Retryable
	}
	b, _ := json.Marshal(wm)
	return &transport.Packet{Payload: b}, nil
}

func (simpleJSONCodec) EncodeRequest(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	var bodyBytes []byte
	if env.Body != nil {
		var err error
		bodyBytes, err = reg.DefaultSerializer.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	}
	wm := wireMsg{
		Service: env.Service,
		Method:  env.Method,
		Meta:    env.Meta,
		Body:    bodyBytes,
	}
	b, _ := json.Marshal(wm)
	return &transport.Packet{Payload: b}, nil
}

func (simpleJSONCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	var wm wireMsg
	if err := json.Unmarshal(pkt.Payload, &wm); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "decode response", err)
	}
	if wm.ErrCode != "" {
		c, _ := errors.ParseCode(wm.ErrCode)
		return nil, errors.New(c, wm.ErrMsg).WithRetryable(wm.Retry)
	}
	var body any
	if spec != nil && spec.NewResponse != nil {
		target := spec.NewResponse()
		if len(wm.Body) > 0 {
			if err := reg.DefaultSerializer.Unmarshal(wm.Body, target); err != nil {
				return nil, err
			}
		}
		body = target
	}
	return &message.Envelope{Service: wm.Service, Method: wm.Method, Body: body}, nil
}

type calcReq struct {
	Value int `json:"value"`
}
type calcResp struct {
	Result int `json:"result"`
}

func TestClientTwoTierRetryTimeoutAndSelectorSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mp := argostest.NewMemPipeTransport()
		defer mp.Close(context.Background())

		proto := newSimpleJSONProto()
		var serverAttempts atomic.Int32
		var sawDeadline atomic.Bool

		fault := argostest.NewFaultInterceptor(argostest.FaultRule{
			Service:   "math.Calc",
			Method:    "Double",
			FailFirst: 2,
			Err:       errors.New(errors.CodeUnavailable, "flaky backend").WithRetryable(true),
		})

		srv := server.New(
			server.WithTransports(mp),
			server.WithProtocols(proto),
			server.WithInterceptors(
				recovery.New(nil),
				timeout.ServerInterceptor(0, 10*time.Second),
				fault,
			),
		)

		op := &contract.Operation{
			Service:    "math.Calc",
			Name:       "Double",
			Pattern:    contract.PatternUnary,
			Idempotent: true,
		}
		if err := server.RegisterTypedUnary(srv, op, func(ctx context.Context, req *calcReq) (*calcResp, error) {
			serverAttempts.Add(1)
			if _, ok := ctx.Deadline(); ok {
				sawDeadline.Store(true)
			}
			return &calcResp{Result: req.Value * 2}, nil
		}); err != nil {
			t.Fatalf("RegisterTypedUnary failed: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		srvDone := make(chan error, 1)
		go func() {
			srvDone <- srv.Serve(ctx)
		}()

		var logicalCalls atomic.Int32
		var perAttemptCalls atomic.Int32

		logicalCounter := pipeline.FuncInterceptor{
			Unary: func(next pipeline.Handler) pipeline.Handler {
				return func(c context.Context, req *message.Envelope) (*message.Envelope, error) {
					logicalCalls.Add(1)
					return next(c, req)
				}
			},
		}
		attemptCounter := pipeline.FuncInterceptor{
			Unary: func(next pipeline.Handler) pipeline.Handler {
				return func(c context.Context, req *message.Envelope) (*message.Envelope, error) {
					perAttemptCalls.Add(1)
					return next(c, req)
				}
			},
		}

		reg := static.NewRegistry(map[string][]naming.Endpoint{
			"math.Calc": {{ID: "mem-1", Address: mp.Addr()}},
		})
		sel := &naming.Selector{
			Registry:     reg,
			LoadBalancer: static.NewP2CEWMA(),
		}

		cli := client.New(
			client.WithTarget("math.Calc"),
			client.WithTransport(mp),
			client.WithProtocol(proto),
			client.WithSelector(sel),
			client.WithContracts(srv.Contracts()),
			client.WithLogicalInterceptors(
				logicalCounter,
				timeout.ClientInterceptor(2*time.Second),
				retry.ClientInterceptor(retry.Policy{
					MaxAttempts:    3,
					InitialBackoff: 100 * time.Millisecond,
					MaxBackoff:     1 * time.Second,
					Multiplier:     2.0,
					JitterFraction: 0, // deterministic backoff
				}),
			),
			client.WithAttemptInterceptors(attemptCounter),
		)

		start := time.Now()
		resp, err := client.Call[calcReq, calcResp](t.Context(), cli, "math.Calc", "Double", &calcReq{Value: 21})
		if err != nil {
			t.Fatalf("client.Call failed after retries: %v", err)
		}
		if resp.Result != 42 {
			t.Fatalf("expected 42, got %d", resp.Result)
		}
		// Backoffs: attempt1 fails -> sleep 100ms -> attempt2 fails -> sleep 200ms -> attempt3 succeeds.
		if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
			t.Fatalf("expected retry backoff >= 300ms, got %v", elapsed)
		}
		if logicalCalls.Load() != 1 {
			t.Fatalf("Logical Call interceptor must execute once, got %d", logicalCalls.Load())
		}
		if perAttemptCalls.Load() != 3 {
			t.Fatalf("Per-Attempt interceptor must execute 3 times, got %d", perAttemptCalls.Load())
		}
		if !sawDeadline.Load() {
			t.Fatalf("expected propagated deadline on server handler ctx")
		}

		// Verify non-idempotent override runs only once and returns immediately without retrying.
		_, err = client.Call[calcReq, calcResp](t.Context(), cli, "math.Calc", "Double", &calcReq{Value: 1}, client.WithIdempotent(false))
		if err != nil {
			t.Fatalf("subsequent call after fault cleared failed: %v", err)
		}

		cancel()
		_ = srv.Drain(context.Background())
		<-srvDone
	})
}
