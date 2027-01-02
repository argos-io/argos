package peer_test

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
)

type jsonTestEnvelope struct {
	Service string          `json:"service"`
	Method  string          `json:"method"`
	Pattern message.Pattern `json:"pattern"`
	CorrID  string          `json:"corr_id"`
	IsResp  bool            `json:"is_resp"`
	Error   string          `json:"error,omitempty"`
	Body    json.RawMessage `json:"body,omitempty"`
}

type jsonTestCodec struct{}

func (jsonTestCodec) Name() string { return "json-test" }

func (jsonTestCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var wire jsonTestEnvelope
	if err := json.Unmarshal(pkt.Payload, &wire); err != nil {
		return nil, nil, errors.Wrap(errors.CodeInvalidArgument, "bad json", err)
	}
	var spec *contract.OperationSpec
	if lookup != nil {
		spec, _ = lookup.LookupOperation(wire.Service, wire.Method)
	}
	var body any
	if len(wire.Body) > 0 {
		var m map[string]string
		_ = json.Unmarshal(wire.Body, &m)
		body = m
	}
	meta := pkt.Headers.Clone()
	meta.Set(peer.HeaderCorrelationID, wire.CorrID)
	return &message.Envelope{
		Service: wire.Service,
		Method:  wire.Method,
		Pattern: wire.Pattern,
		Meta:    meta,
		Body:    body,
	}, spec, nil
}

func (jsonTestCodec) EncodeResponse(_ context.Context, env *message.Envelope, respErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	wire := jsonTestEnvelope{IsResp: true}
	if env != nil {
		wire.Service = env.Service
		wire.Method = env.Method
		wire.Pattern = env.Pattern
		wire.CorrID = env.Meta.Get(peer.HeaderCorrelationID)
		if env.Body != nil {
			b, _ := json.Marshal(env.Body)
			wire.Body = b
		}
	}
	if respErr != nil {
		wire.Error = respErr.Error()
	}
	payload, _ := json.Marshal(wire)
	return &transport.Packet{
		Headers: message.Metadata{
			peer.HeaderFrameKind: []string{peer.KindResponse},
		},
		Payload: payload,
	}, nil
}

func (jsonTestCodec) EncodeRequest(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	b, _ := json.Marshal(env.Body)
	wire := jsonTestEnvelope{
		Service: env.Service,
		Method:  env.Method,
		Pattern: env.Pattern,
		CorrID:  env.Meta.Get(peer.HeaderCorrelationID),
		Body:    b,
	}
	payload, _ := json.Marshal(wire)
	return &transport.Packet{
		Headers: env.Meta.Clone(),
		Payload: payload,
	}, nil
}

func (jsonTestCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, _ *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	var wire jsonTestEnvelope
	if err := json.Unmarshal(pkt.Payload, &wire); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "bad resp", err)
	}
	if wire.Error != "" {
		return nil, errors.New(errors.CodeInternal, wire.Error)
	}
	var m map[string]string
	if len(wire.Body) > 0 {
		_ = json.Unmarshal(wire.Body, &m)
	}
	return &message.Envelope{
		Service: wire.Service,
		Method:  wire.Method,
		Body:    m,
	}, nil
}

type peerTestHandshaker struct{}

func (peerTestHandshaker) ServerHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return &protocol.SimpleSession{SessionID: "sess-srv-1", ProtoName: "test-peer"}, nil
}
func (peerTestHandshaker) ClientHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return &protocol.SimpleSession{SessionID: "sess-cli-1", ProtoName: "test-peer"}, nil
}

type peerTestControl struct {
	pings atomic.Int32
}

func (c *peerTestControl) HandleControl(_ context.Context, _ transport.PacketStream, pkt *transport.Packet) (bool, error) {
	if pkt.Flags == 0x40 {
		c.pings.Add(1)
		return true, nil
	}
	return false, nil
}

type peerTestProto struct {
	ctrl *peerTestControl
}

func (p *peerTestProto) Name() string                            { return "test-peer" }
func (p *peerTestProto) Match(transport.StreamHead) bool         { return true }
func (p *peerTestProto) NewFramer() transport.Framer             { return envelope5.Framer{} }
func (p *peerTestProto) Codec() codec.EnvelopeCodec              { return jsonTestCodec{} }
func (p *peerTestProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (p *peerTestProto) Handshaker() protocol.Handshaker         { return peerTestHandshaker{} }
func (p *peerTestProto) ControlHandler() protocol.ControlHandler { return p.ctrl }

type pipePacketStream struct {
	ctx  context.Context
	in   chan *transport.Packet
	out  chan *transport.Packet
	done chan struct{}
	once sync.Once
}

func newPipePacketPair(ctx context.Context) (*pipePacketStream, *pipePacketStream) {
	a2b := make(chan *transport.Packet, 16)
	b2a := make(chan *transport.Packet, 16)
	doneA := make(chan struct{})
	doneB := make(chan struct{})
	return &pipePacketStream{ctx: ctx, in: b2a, out: a2b, done: doneA},
		&pipePacketStream{ctx: ctx, in: a2b, out: b2a, done: doneB}
}

func (p *pipePacketStream) Context() context.Context                              { return p.ctx }
func (p *pipePacketStream) Head() transport.StreamHead                            { return transport.StreamHead{Scheme: "pipe"} }
func (p *pipePacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (p *pipePacketStream) Trailers() message.Metadata                            { return nil }
func (p *pipePacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (p *pipePacketStream) CloseWrite() error                                     { return nil }
func (p *pipePacketStream) Close() error {
	p.once.Do(func() { close(p.done) })
	return nil
}
func (p *pipePacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case pkt := <-p.in:
		return pkt, nil
	case <-p.done:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, io.EOF
	}
}
func (p *pipePacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	select {
	case p.out <- pkt:
		return nil
	case <-p.done:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return errors.From(ctx.Err())
	}
}

func TestBidirectionalPeerAndControlIsolation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srvPS, cliPS := newPipePacketPair(ctx)
	ctrl := &peerTestControl{}
	proto := &peerTestProto{ctrl: ctrl}

	srvPeer := peer.New(srvPS, proto, peer.WithRole(peer.RoleServer))
	cliPeer := peer.New(cliPS, proto, peer.WithRole(peer.RoleClient))

	var bizCalls atomic.Int32
	srvSpec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "mcp.Server", Name: "Echo", Pattern: contract.PatternUnary},
	}
	if err := srvPeer.Handle(srvSpec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		bizCalls.Add(1)
		if req.Session == nil || req.Session.ID() != "sess-srv-1" {
			return nil, errors.New(errors.CodeInternal, "missing handshake session")
		}
		return &message.Envelope{Body: req.Body}, nil
	}); err != nil {
		t.Fatalf("srvPeer.Handle failed: %v", err)
	}

	cliSpec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "mcp.Client", Name: "Sample", Pattern: contract.PatternUnary},
	}
	if err := cliPeer.Handle(cliSpec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		bizCalls.Add(1)
		if req.Session == nil || req.Session.ID() != "sess-cli-1" {
			return nil, errors.New(errors.CodeInternal, "missing client handshake session")
		}
		return &message.Envelope{Body: map[string]string{"sampled": "yes"}}, nil
	}); err != nil {
		t.Fatalf("cliPeer.Handle failed: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = srvPeer.Run(ctx) }()
	go func() { defer wg.Done(); _ = cliPeer.Run(ctx) }()

	// Inject L2 control frame directly; must be absorbed by ControlHandler and never reach handlers.
	_ = cliPS.WritePacket(ctx, &transport.Packet{Flags: 0x40})

	// 1) Client -> Server call
	resp1, err := cliPeer.Invoke(ctx, &message.Envelope{
		Service: "mcp.Server",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    map[string]string{"msg": "ping"},
	}, srvSpec)
	if err != nil {
		t.Fatalf("cliPeer.Invoke failed: %v", err)
	}
	if resp1.Body.(map[string]string)["msg"] != "ping" {
		t.Fatalf("unexpected resp1: %+v", resp1.Body)
	}

	// 2) Server -> Client reverse call on the SAME connection
	resp2, err := srvPeer.Invoke(ctx, &message.Envelope{
		Service: "mcp.Client",
		Method:  "Sample",
		Pattern: message.PatternUnary,
		Body:    map[string]string{"prompt": "hi"},
	}, cliSpec)
	if err != nil {
		t.Fatalf("srvPeer.Invoke reverse call failed: %v", err)
	}
	if resp2.Body.(map[string]string)["sampled"] != "yes" {
		t.Fatalf("unexpected reverse resp2: %+v", resp2.Body)
	}

	if ctrl.pings.Load() != 1 {
		t.Fatalf("expected ControlHandler to consume 1 ping frame, got %d", ctrl.pings.Load())
	}
	if bizCalls.Load() != 2 {
		t.Fatalf("expected exactly 2 business calls, got %d", bizCalls.Load())
	}

	cancel()
	_ = srvPS.Close()
	_ = cliPS.Close()
	wg.Wait()
}

func TestPeerUnhandle(t *testing.T) {
	t.Parallel()
	p := peer.New(nil, &peerTestProto{})
	if p.Unhandle("svc", "Missing") {
		t.Fatal("expected false for missing handler")
	}
	spec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "svc", Name: "Echo", Pattern: contract.PatternUnary},
	}
	if err := p.Handle(spec, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		return env, nil
	}); err != nil {
		t.Fatalf("Handle failed: %v", err)
	}
	if !p.Unhandle("svc", "Echo") {
		t.Fatal("expected true for registered handler")
	}
	if p.Unhandle("svc", "Echo") {
		t.Fatal("expected false after already unhandled")
	}
	// Re-register succeeds.
	if err := p.Handle(spec, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		return env, nil
	}); err != nil {
		t.Fatalf("re-Handle failed: %v", err)
	}
}
