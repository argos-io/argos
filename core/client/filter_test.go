package client_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

type cliTestCodec struct{}

func (cliTestCodec) Name() string { return "cli-test" }
func (cliTestCodec) DecodeRequest(context.Context, transport.PacketStream, *transport.Packet, contract.OperationLookup, *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return nil, nil, nil
}
func (cliTestCodec) EncodeResponse(context.Context, *message.Envelope, error, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return nil, nil
}
func (cliTestCodec) EncodeRequest(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	p := []byte("")
	if s, ok := env.Body.(string); ok {
		p = []byte(s)
	}
	return &transport.Packet{Payload: p}, nil
}
func (cliTestCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, _ *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{Body: string(pkt.Payload)}, nil
}

type cliTestProto struct{}

func (cliTestProto) Name() string                            { return "clitest" }
func (cliTestProto) Match(transport.StreamHead) bool         { return true }
func (cliTestProto) NewFramer() transport.Framer             { return nil }
func (cliTestProto) Codec() codec.EnvelopeCodec              { return cliTestCodec{} }
func (cliTestProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (cliTestProto) Handshaker() protocol.Handshaker         { return nil }
func (cliTestProto) ControlHandler() protocol.ControlHandler { return nil }

type mockClientPS struct {
	ctx  context.Context
	head transport.StreamHead
	resp chan *transport.Packet
	sent []*transport.Packet
	mu   sync.Mutex
	fail error
}

func (m *mockClientPS) Context() context.Context                              { return m.ctx }
func (m *mockClientPS) Head() transport.StreamHead                            { return m.head }
func (m *mockClientPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (m *mockClientPS) Trailers() message.Metadata                            { return nil }
func (m *mockClientPS) WriteTrailers(message.Metadata) error                  { return nil }
func (m *mockClientPS) CloseWrite() error                                     { return nil }
func (m *mockClientPS) Close() error                                          { return nil }
func (m *mockClientPS) WritePacket(_ context.Context, pkt *transport.Packet) error {
	if m.fail != nil {
		return m.fail
	}
	m.mu.Lock()
	m.sent = append(m.sent, pkt)
	m.mu.Unlock()
	m.resp <- &transport.Packet{Payload: []byte("reply:" + string(pkt.Payload))}
	return nil
}
func (m *mockClientPS) ReadPacket(context.Context) (*transport.Packet, error) {
	select {
	case p, ok := <-m.resp:
		if !ok {
			return nil, io.EOF
		}
		return p, nil
	default:
		return nil, io.EOF
	}
}

type mockClientTr struct {
	mu       sync.Mutex
	attempts int
}

func (t *mockClientTr) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "packet only")
}
func (t *mockClientTr) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	t.mu.Lock()
	t.attempts++
	n := t.attempts
	t.mu.Unlock()
	var fail error
	if n == 1 && target.Address == "ep-1:8080" {
		fail = errors.New(errors.CodeUnavailable, "ep-1 transient failure").WithRetryable(true)
	}
	return &mockClientPS{ctx: ctx, head: head, resp: make(chan *transport.Packet, 4), fail: fail}, nil
}
func (t *mockClientTr) IsSingleSession() bool       { return false }
func (t *mockClientTr) Close(context.Context) error { return nil }

type seqRegistry struct {
	idx int
	mu  sync.Mutex
}

func (r *seqRegistry) Resolve(context.Context, string) ([]naming.Endpoint, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.idx++
	if r.idx == 1 {
		return []naming.Endpoint{{ID: "ep-1", Address: "ep-1:8080"}}, nil
	}
	return []naming.Endpoint{{ID: "ep-2", Address: "ep-2:8080"}}, nil
}
func (r *seqRegistry) Watch(context.Context, string) (<-chan naming.Event, error) { return nil, nil }

type cliCtxKey string

const keyLogical cliCtxKey = "logical-val"

func TestClientFiltersCallInfoOpenStreamAndDoStream(t *testing.T) {
	t.Parallel()

	var log []string
	var mu sync.Mutex
	addLog := func(s string) {
		mu.Lock()
		log = append(log, s)
		mu.Unlock()
	}

	retryLogical := pipeline.FilterSpec{
		Name:     "simple-retry",
		Priority: 100,
		Interceptor: pipeline.FuncInterceptor{
			Unary: func(next pipeline.Handler) pipeline.Handler {
				return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
					info, ok := pipeline.CallInfoFromContext(ctx)
					if !ok || info.Stage != pipeline.StageClientLogical || info.Endpoint != nil {
						t.Fatalf("expected StageClientLogical with nil Endpoint, got ok=%v info=%+v", ok, info)
					}
					addLog("logical-unary")
					ctx = context.WithValue(ctx, keyLogical, "trace-123")
					resp, err := next(ctx, req)
					if err != nil {
						return next(ctx, req)
					}
					return resp, nil
				}
			},
			Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
				return func(ctx context.Context, s pipeline.Stream) error {
					addLog("logical-stream")
					return next(context.WithValue(ctx, keyLogical, "stream-trace"), s)
				}
			},
		},
	}

	logicalStreamHook := pipeline.FilterSpec{
		Name:     "logical-stream-hook",
		Priority: 150,
		Interceptor: pipeline.HookFilter{
			OnSend: func(ctx context.Context, msg *message.Envelope) (*message.Envelope, error) {
				addLog("logical-onsend:" + msg.Body.(string))
				return msg, nil
			},
			OnRecv: func(ctx context.Context, msg *message.Envelope, err error) (*message.Envelope, error) {
				if err == nil && msg != nil {
					addLog("logical-onrecv:" + msg.Body.(string))
				}
				return msg, err
			},
		},
	}

	attemptFilter := pipeline.FilterSpec{
		Name:     "attempt-inspect",
		Priority: 200,
		Interceptor: pipeline.FuncInterceptor{
			Unary: func(next pipeline.Handler) pipeline.Handler {
				return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
					info, ok := pipeline.CallInfoFromContext(ctx)
					if !ok || info.Stage != pipeline.StageClientAttempt || info.Endpoint == nil {
						t.Fatalf("expected StageClientAttempt with Endpoint populated, got ok=%v info=%+v", ok, info)
					}
					if ctx.Value(keyLogical) != "trace-123" {
						t.Fatalf("expected logical context propagated into attempt")
					}
					addLog(fmt.Sprintf("attempt-%d:%s", info.Attempt, info.Endpoint.Address))
					return next(ctx, req)
				}
			},
			Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
				return func(ctx context.Context, s pipeline.Stream) error {
					info, ok := pipeline.CallInfoFromContext(ctx)
					if !ok || info.Stage != pipeline.StageClientAttempt || info.Endpoint == nil {
						t.Fatalf("expected StageClientAttempt in stream, got ok=%v info=%+v", ok, info)
					}
					if s.Context().Value(keyLogical) != "stream-trace" {
						t.Fatalf("expected Stream.Context() synced from logical filter, got %v", s.Context().Value(keyLogical))
					}
					addLog("attempt-stream:" + info.Endpoint.Address)
					return next(ctx, s)
				}
			},
		},
	}

	pktFilter := transport.PacketFilterSpec{
		Name: "cli-pkt",
		Filter: transport.FuncPacketFilter{
			Write: func(next transport.PacketHandler) transport.PacketHandler {
				return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
					addLog("pkt-write:" + info.PeerAddr)
					return next(ctx, info, pkt)
				}
			},
		},
	}

	cli := client.New(
		client.WithTarget("demo.Svc"),
		client.WithTransport(&mockClientTr{}),
		client.WithProtocol(cliTestProto{}),
		client.WithSelector(&naming.Selector{Registry: &seqRegistry{}}),
		client.WithLogicalFilters(retryLogical, logicalStreamHook),
		client.WithAttemptFilters(attemptFilter),
		client.WithPacketFilters(pktFilter),
	)

	// 1. Unary with retry verifying Attempt=1 -> ep-1 then Attempt=2 -> ep-2
	respEnv, err := cli.InvokeDynamic(t.Context(), "demo.Svc", "Ping", "ping")
	if err != nil || respEnv.Body != "reply:ping" {
		t.Fatalf("unexpected InvokeDynamic result: %+v err=%v", respEnv, err)
	}

	// 2. OpenStream gets wrapped by BOTH Logical (including HookFilter OnSend/OnRecv) and Attempt filters!
	st, err := cli.OpenStream(t.Context(), "demo.Svc", "Chat", nil)
	if err != nil {
		t.Fatalf("OpenStream failed: %v", err)
	}
	if err := st.Send(&message.Envelope{Body: "open-m1"}); err != nil {
		t.Fatalf("OpenStream Send failed: %v", err)
	}
	m, err := st.Recv()
	if err != nil || m.Body != "reply:open-m1" {
		t.Fatalf("OpenStream Recv failed: %+v err=%v", m, err)
	}
	_ = st.CloseSend()

	// 3. DoStream runs full lifecycle cleanly
	err = cli.DoStream(t.Context(), "demo.Svc", "Chat", nil, func(ctx context.Context, s pipeline.Stream) error {
		if err := s.Send(&message.Envelope{Body: "do-m1"}); err != nil {
			return err
		}
		got, err := s.Recv()
		if err != nil || got.Body != "reply:do-m1" {
			t.Fatalf("DoStream Recv failed: %+v err=%v", got, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DoStream failed: %v", err)
	}

	want := []string{
		"logical-unary",
		"attempt-1:ep-1:8080",
		"pkt-write:ep-1:8080",
		"attempt-2:ep-2:8080",
		"pkt-write:ep-2:8080",
		"logical-stream",
		"attempt-stream:ep-2:8080",
		"logical-onsend:open-m1",
		"pkt-write:ep-2:8080",
		"logical-onrecv:reply:open-m1",
		"logical-stream",
		"attempt-stream:ep-2:8080",
		"logical-onsend:do-m1",
		"pkt-write:ep-2:8080",
		"logical-onrecv:reply:do-m1",
	}
	mu.Lock()
	gotLog := slices.Clone(log)
	mu.Unlock()
	if !slices.Equal(gotLog, want) {
		t.Fatalf("unexpected client filter trace:\n got: %v\nwant: %v", gotLog, want)
	}
}
