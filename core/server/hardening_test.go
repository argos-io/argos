package server_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type capture501ByteStream struct {
	head    transport.StreamHead
	outHead transport.StreamHead
}

func (c *capture501ByteStream) Context() context.Context   { return context.Background() }
func (c *capture501ByteStream) Head() transport.StreamHead { return c.head }
func (c *capture501ByteStream) WriteHead(_ context.Context, h transport.StreamHead) error {
	c.outHead = h.Clone()
	return nil
}
func (c *capture501ByteStream) Reader() io.Reader                 { return bytes.NewReader(nil) }
func (c *capture501ByteStream) Writer() io.Writer                 { return io.Discard }
func (c *capture501ByteStream) Flush() error                      { return nil }
func (c *capture501ByteStream) Trailers() message.Metadata        { return nil }
func (c *capture501ByteStream) WriteTrailers(message.Metadata) error { return nil }
func (c *capture501ByteStream) CloseWrite() error                 { return nil }
func (c *capture501ByteStream) Close() error                      { return nil }

type oneShotByteTransport struct {
	bs *capture501ByteStream
}

func (o *oneShotByteTransport) Serve(ctx context.Context, onStream func(context.Context, transport.ByteStream)) error {
	onStream(ctx, o.bs)
	return nil
}
func (o *oneShotByteTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "unused")
}
func (o *oneShotByteTransport) Addr() string                { return "mem" }
func (o *oneShotByteTransport) Close(context.Context) error { return nil }

type ctxCheckStreamCodec struct {
	seenVal *string
}

func (c ctxCheckStreamCodec) Name() string { return "ctxcheck" }
func (c ctxCheckStreamCodec) DecodeRequest(ctx context.Context, _ transport.PacketStream, pkt *transport.Packet, _ contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if v, ok := ctx.Value(ctxFilterKey{}).(string); ok && c.seenVal != nil {
		*c.seenVal = v
	}
	return &message.Envelope{Service: "svc", Method: "Stream", Pattern: message.PatternBidiStream, Raw: pkt.Payload}, &contract.OperationSpec{
		Operation: &contract.Operation{Service: "svc", Name: "Stream", Pattern: contract.PatternBidiStream},
	}, nil
}
func (c ctxCheckStreamCodec) EncodeResponse(ctx context.Context, _ *message.Envelope, respErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	if v, ok := ctx.Value(ctxFilterKey{}).(string); ok && c.seenVal != nil {
		*c.seenVal = v
	}
	if respErr != nil {
		return &transport.Packet{Payload: []byte(respErr.Error())}, nil
	}
	return &transport.Packet{Payload: []byte("ok")}, nil
}
func (c ctxCheckStreamCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (c ctxCheckStreamCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type ctxFilterKey struct{}

type ctxCheckProto struct{ cdc codec.EnvelopeCodec }

func (p ctxCheckProto) Name() string                            { return "ctxcheck" }
func (p ctxCheckProto) Match(transport.StreamHead) bool         { return true }
func (p ctxCheckProto) NewFramer() transport.Framer             { return nil }
func (p ctxCheckProto) Codec() codec.EnvelopeCodec              { return p.cdc }
func (p ctxCheckProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (p ctxCheckProto) Handshaker() protocol.Handshaker         { return nil }
func (p ctxCheckProto) ControlHandler() protocol.ControlHandler { return nil }

type twoPktStream struct {
	pkts []*transport.Packet
	sent []*transport.Packet
}

func (s *twoPktStream) Context() context.Context                              { return context.Background() }
func (s *twoPktStream) Head() transport.StreamHead                            { return transport.StreamHead{Scheme: "mem"} }
func (s *twoPktStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *twoPktStream) Trailers() message.Metadata                            { return nil }
func (s *twoPktStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *twoPktStream) CloseWrite() error                                     { return nil }
func (s *twoPktStream) Close() error                                          { return nil }
func (s *twoPktStream) ReadPacket(context.Context) (*transport.Packet, error) {
	if len(s.pkts) == 0 {
		return nil, io.EOF
	}
	p := s.pkts[0]
	s.pkts = s.pkts[1:]
	return p, nil
}
func (s *twoPktStream) WritePacket(_ context.Context, p *transport.Packet) error {
	s.sent = append(s.sent, p)
	return nil
}

type oneShotPacketTransport struct{ ps transport.PacketStream }

func (o *oneShotPacketTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "unused")
}
func (o *oneShotPacketTransport) ServePackets(ctx context.Context, fn func(context.Context, transport.PacketStream)) error {
	fn(ctx, o.ps)
	return nil
}
func (o *oneShotPacketTransport) Addr() string                { return "mem" }
func (o *oneShotPacketTransport) Close(context.Context) error { return nil }

func TestServerHardening501StatusNonMutatingRegisterAndStreamFilterContext(t *testing.T) {
	t.Parallel()

	// 1. Unmatched ByteStream writes canonical "http.status": "501".
	bs := &capture501ByteStream{head: transport.StreamHead{Method: "POST", Path: "/unknown"}}
	s501 := server.New(server.WithTransports(nil, &oneShotByteTransport{bs: bs}))
	if err := s501.Serve(t.Context()); err != nil {
		t.Fatalf("Serve 501: %v", err)
	}
	if bs.outHead.Attrs["http.status"] != "501" {
		t.Fatalf("expected http.status=501, got %+v", bs.outHead.Attrs)
	}

	// 2. RegisterTypedUnary must not mutate caller's Operation.Pattern, and Serve after Drain returns FailedPrecondition even with 0 transports.
	callerOp := &contract.Operation{Service: "svc", Name: "Ping"}
	s0 := server.New()
	if err := server.RegisterTypedUnary(s0, callerOp, func(_ context.Context, r *struct{}) (*struct{}, error) { return r, nil }); err != nil {
		t.Fatal(err)
	}
	if callerOp.Pattern != "" {
		t.Fatalf("RegisterTypedUnary mutated caller Operation.Pattern to %q", callerOp.Pattern)
	}
	if err := s0.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s0.Serve(t.Context()); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected FailedPrecondition on Serve after Drain with 0 transports, got %v", err)
	}

	// 3. Stream filter context propagates into serverPipelineStream Send/Recv, and dispatchError recovers filter panics.
	var seenInCodec string
	ps := &twoPktStream{pkts: []*transport.Packet{{Payload: []byte("m1")}, {Payload: []byte("m2")}}}
	srv := server.New(
		server.WithProtocols(ctxCheckProto{cdc: ctxCheckStreamCodec{seenVal: &seenInCodec}}),
		server.WithTransports(&oneShotPacketTransport{ps: ps}),
		server.WithFilters(pipeline.FilterSpec{
			Name:     "ctx-and-panic",
			Priority: 100,
			Interceptor: pipeline.HookFilter{
				Before: func(ctx context.Context, _ *message.Envelope) (context.Context, error) {
					panic("filter boom on unimplemented error path")
				},
				OnStreamStart: func(ctx context.Context, _ pipeline.Stream) (context.Context, error) {
					return context.WithValue(ctx, ctxFilterKey{}, "from-stream-filter"), nil
				},
			},
		}),
	)
	if err := srv.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{Service: "svc", Name: "Stream", Pattern: contract.PatternBidiStream},
	}, func(_ context.Context, st pipeline.Stream) error {
		if _, err := st.Recv(); err != nil {
			return err
		}
		if _, err := st.Recv(); err != nil {
			return err
		}
		return st.Send(&message.Envelope{Body: []byte("pong")})
	}); err != nil {
		t.Fatal(err)
	}
	if err := srv.Serve(t.Context()); err != nil {
		t.Fatalf("Serve stream: %v", err)
	}
	if seenInCodec != "from-stream-filter" {
		t.Fatalf("expected post-filter context in codec, got %q", seenInCodec)
	}

	// Dispatch an unimplemented unary packet whose error filter panics: must recover cleanly instead of crashing.
	psErr := &twoPktStream{pkts: []*transport.Packet{{Payload: []byte("unimpl")}}}
	srvPanic := server.New(
		server.WithProtocols(ctxCheckProto{cdc: unimplTestCodec{}}),
		server.WithTransports(&oneShotPacketTransport{ps: psErr}),
		server.WithFilters(pipeline.FilterSpec{
			Name:     "panic-on-err",
			Priority: 100,
			Interceptor: pipeline.HookFilter{
				Before: func(context.Context, *message.Envelope) (context.Context, error) {
					panic("dispatchError filter panic")
				},
			},
		}),
	)
	if err := srvPanic.Serve(t.Context()); err != nil {
		t.Fatalf("Serve dispatchError panic recovery: %v", err)
	}
	if len(psErr.sent) != 1 {
		t.Fatalf("expected 1 sanitized internal error packet after filter panic, got %d", len(psErr.sent))
	}
}

type unimplTestCodec struct{}

func (unimplTestCodec) Name() string { return "unimpl" }
func (unimplTestCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, _ *transport.Packet, _ contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return &message.Envelope{Service: "svc", Method: "Missing", Pattern: message.PatternUnary}, nil, nil
}
func (unimplTestCodec) EncodeResponse(_ context.Context, _ *message.Envelope, respErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{Payload: []byte(errors.CodeOf(respErr).String())}, nil
}
func (unimplTestCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (unimplTestCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}
