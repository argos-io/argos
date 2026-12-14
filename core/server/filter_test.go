package server_test

import (
	"context"
	"encoding/json"
	"io"
	"slices"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type filterTestWire struct {
	Service string `json:"s"`
	Method  string `json:"m"`
	Payload string `json:"p,omitempty"`
	Error   string `json:"err,omitempty"`
	Code    int    `json:"code,omitempty"`
	BadWire bool   `json:"bad_wire,omitempty"`
}

type filterTestCodec struct{}

func (filterTestCodec) Name() string { return "filter-test" }
func (filterTestCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var w filterTestWire
	if err := json.Unmarshal(pkt.Payload, &w); err != nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "malformed json")
	}
	var spec *contract.OperationSpec
	if lookup != nil {
		spec, _ = lookup.LookupOperation(w.Service, w.Method)
	}
	env := &message.Envelope{
		Service: w.Service,
		Method:  w.Method,
		Pattern: message.PatternUnary,
		Meta:    pkt.Headers.Clone(),
		Body:    w.Payload,
	}
	if spec != nil && spec.Operation != nil {
		env.Pattern = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	if w.BadWire {
		return env, spec, errors.New(errors.CodeInvalidArgument, "bad semantic payload")
	}
	return env, spec, nil
}
func (filterTestCodec) EncodeResponse(_ context.Context, env *message.Envelope, respErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	w := filterTestWire{}
	if env != nil {
		w.Service = env.Service
		w.Method = env.Method
		if s, ok := env.Body.(string); ok {
			w.Payload = s
		}
	}
	if respErr != nil {
		ae := errors.From(respErr)
		w.Error = ae.Message
		w.Code = int(ae.Code)
	}
	b, _ := json.Marshal(w)
	return &transport.Packet{Payload: b}, nil
}
func (filterTestCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (filterTestCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type filterTestProto struct{}

func (filterTestProto) Name() string                            { return "filtertest" }
func (filterTestProto) Match(transport.StreamHead) bool         { return true }
func (filterTestProto) NewFramer() transport.Framer             { return envelope5.Framer{} }
func (filterTestProto) Codec() codec.EnvelopeCodec              { return filterTestCodec{} }
func (filterTestProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (filterTestProto) Handshaker() protocol.Handshaker         { return nil }
func (filterTestProto) ControlHandler() protocol.ControlHandler { return nil }

type streamCtxKey string

const srvFilterKey streamCtxKey = "srv-filter-key"

func newRichMockPS(ctx context.Context) *mockPS {
	return &mockPS{
		ctx:  ctx,
		in:   make(chan *transport.Packet, 8),
		out:  make(chan *transport.Packet, 8),
		done: make(chan struct{}),
	}
}

func TestServerFilterAllPathsAndCallInfo(t *testing.T) {
	t.Parallel()

	tr := newChanServerTransport()
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	auditFilter := pipeline.FilterSpec{
		Name:     "audit",
		Priority: 100,
		Stages:   []pipeline.Stage{pipeline.StageServer},
		Interceptor: pipeline.HookFilter{
			Before: func(ctx context.Context, req *message.Envelope) (context.Context, error) {
				info, ok := pipeline.CallInfoFromContext(ctx)
				if !ok || info.Protocol != "filtertest" {
					t.Fatalf("expected CallInfo with protocol filtertest, got ok=%v info=%+v", ok, info)
				}
				se := ""
				if info.Operation != nil {
					se = string(info.Operation.SideEffect)
				}
				record("before:" + info.FullMethod() + ":" + se)
				return context.WithValue(ctx, srvFilterKey, "injected"), nil
			},
			After: func(ctx context.Context, _ *message.Envelope, resp *message.Envelope, err error) (*message.Envelope, error) {
				status := "ok"
				if err != nil {
					status = errors.CodeOf(err).String()
				}
				record("after:" + status)
				return resp, err
			},
			OnStreamStart: func(ctx context.Context, _ pipeline.Stream) (context.Context, error) {
				info, ok := pipeline.CallInfoFromContext(ctx)
				if !ok || info.Protocol != "filtertest" {
					t.Fatalf("missing CallInfo in OnStreamStart")
				}
				record("stream-start:" + info.FullMethod())
				return context.WithValue(ctx, srvFilterKey, "stream-injected"), nil
			},
			OnRecv: func(ctx context.Context, msg *message.Envelope, err error) (*message.Envelope, error) {
				if err == nil && msg != nil {
					record("stream-recv:" + msg.Body.(string))
				}
				return msg, err
			},
			OnSend: func(ctx context.Context, msg *message.Envelope) (*message.Envelope, error) {
				record("stream-send:" + msg.Body.(string))
				return msg, nil
			},
			OnStreamEnd: func(_ context.Context, _ pipeline.Stream, err error) error {
				record("stream-end")
				return err
			},
		},
	}

	pktGuard := transport.PacketFilterSpec{
		Name: "pkt-guard",
		Filter: transport.FuncPacketFilter{
			Read: func(next transport.PacketHandler) transport.PacketHandler {
				return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
					p, err := next(ctx, info, pkt)
					if err != nil {
						return nil, err
					}
					if string(p.Payload) == "REJECT_HMAC" {
						return nil, errors.New(errors.CodeUnauthenticated, "bad packet hmac")
					}
					record("pkt-in:" + info.Protocol)
					return p, nil
				}
			},
		},
	}

	srv := server.New(
		server.WithTransports(tr),
		server.WithProtocols(filterTestProto{}),
		server.WithFilters(auditFilter),
		server.WithPacketFilters(pktGuard),
	)

	_ = srv.RegisterUnary(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service:    "demo.OrderSvc",
			Name:       "Delete",
			Pattern:    contract.PatternUnary,
			SideEffect: contract.SideEffectDestructive,
		},
	}, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		if ctx.Value(srvFilterKey) != "injected" {
			t.Fatalf("expected context value from Before hook")
		}
		record("biz:" + req.Body.(string))
		return &message.Envelope{Service: req.Service, Method: req.Method, Body: "deleted"}, nil
	})

	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "demo.ChatSvc",
			Name:    "Chat",
			Pattern: contract.PatternBidiStream,
		},
	}, func(ctx context.Context, s pipeline.Stream) error {
		// Stream.Context() must automatically reflect OnStreamStart context value.
		if s.Context().Value(srvFilterKey) != "stream-injected" {
			t.Fatalf("expected s.Context() == stream-injected, got %v", s.Context().Value(srvFilterKey))
		}
		for {
			msg, err := s.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if err := s.Send(&message.Envelope{Service: msg.Service, Method: msg.Method, Body: "echo:" + msg.Body.(string)}); err != nil {
				return err
			}
		}
	})

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(runCtx) }()

	// 1. Connection 1: valid Unary, decodeErr, Unimplemented
	ps1 := newRichMockPS(runCtx)
	tr.accept <- ps1

	unaryWire, _ := json.Marshal(filterTestWire{Service: "demo.OrderSvc", Method: "Delete", Payload: "ord-1"})
	ps1.in <- &transport.Packet{Payload: unaryWire}
	<-ps1.out

	badWire, _ := json.Marshal(filterTestWire{Service: "demo.OrderSvc", Method: "Delete", BadWire: true})
	ps1.in <- &transport.Packet{Payload: badWire}
	respBad := <-ps1.out
	var decBad filterTestWire
	_ = json.Unmarshal(respBad.Payload, &decBad)
	if errors.Code(decBad.Code) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument response, got %v", decBad)
	}

	unimplWire, _ := json.Marshal(filterTestWire{Service: "demo.OrderSvc", Method: "Missing"})
	ps1.in <- &transport.Packet{Payload: unimplWire}
	respUnimpl := <-ps1.out
	var decUnimpl filterTestWire
	_ = json.Unmarshal(respUnimpl.Payload, &decUnimpl)
	if errors.Code(decUnimpl.Code) != errors.CodeUnimplemented {
		t.Fatalf("expected CodeUnimplemented, got %v", decUnimpl)
	}
	_ = ps1.Close()

	// 2. Connection 2: Bidi Stream
	ps2 := newRichMockPS(runCtx)
	tr.accept <- ps2
	chatWire, _ := json.Marshal(filterTestWire{Service: "demo.ChatSvc", Method: "Chat", Payload: "hi"})
	ps2.in <- &transport.Packet{Payload: chatWire}
	echoPkt := <-ps2.out
	var decEcho filterTestWire
	_ = json.Unmarshal(echoPkt.Payload, &decEcho)
	if decEcho.Payload != "echo:hi" {
		t.Fatalf("expected echo:hi, got %+v", decEcho)
	}
	_ = ps2.Close()

	// 3. Connection 3: PacketFilter error produces canonical error response before close
	ps3 := newRichMockPS(runCtx)
	tr.accept <- ps3
	ps3.in <- &transport.Packet{Payload: []byte("REJECT_HMAC")}
	pktErrPkt := <-ps3.out
	var decPktErr filterTestWire
	_ = json.Unmarshal(pktErrPkt.Payload, &decPktErr)
	if errors.Code(decPktErr.Code) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated from PacketFilter rejection, got %+v", decPktErr)
	}
	_ = ps3.Close()

	cancel()
	<-srvDone

	mu.Lock()
	gotEvents := slices.Clone(events)
	mu.Unlock()

	wantSub := []string{
		"pkt-in:filtertest",
		"before:demo.OrderSvc/Delete:destructive",
		"biz:ord-1",
		"after:ok",
		"pkt-in:filtertest",
		"before:demo.OrderSvc/Delete:destructive",
		"after:invalid_argument",
		"pkt-in:filtertest",
		"before:demo.OrderSvc/Missing:",
		"after:unimplemented",
		"pkt-in:filtertest",
		"stream-start:demo.ChatSvc/Chat",
		"stream-recv:hi",
		"stream-send:echo:hi",
		"stream-end",
	}
	if !slices.Equal(gotEvents, wantSub) {
		t.Fatalf("unexpected server filter events:\n got: %v\nwant: %v", gotEvents, wantSub)
	}
}
