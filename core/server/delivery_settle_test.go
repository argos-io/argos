package server_test

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type mqEvent struct {
	Mode string `json:"mode"`
}

type mqEmpty struct{}

type settleOutcome struct {
	kind    string
	requeue bool
	reason  string
}

type mockDelivery struct {
	noDLQ    bool
	mu       sync.Mutex
	outcomes []settleOutcome
	settled  chan settleOutcome
}

func newMockDelivery(noDLQ bool) *mockDelivery {
	return &mockDelivery{
		noDLQ:   noDLQ,
		settled: make(chan settleOutcome, 4),
	}
}

func (d *mockDelivery) Ack(context.Context) error {
	o := settleOutcome{kind: "ack"}
	d.mu.Lock()
	d.outcomes = append(d.outcomes, o)
	d.mu.Unlock()
	d.settled <- o
	return nil
}

func (d *mockDelivery) Nack(_ context.Context, opts message.NackOptions) error {
	var reason string
	if opts.Reason != nil {
		reason = opts.Reason.Error()
	}
	o := settleOutcome{kind: "nack", requeue: opts.Requeue, reason: reason}
	d.mu.Lock()
	d.outcomes = append(d.outcomes, o)
	d.mu.Unlock()
	d.settled <- o
	return nil
}

func (d *mockDelivery) DeadLetter(_ context.Context, reasonErr error) error {
	if d.noDLQ {
		return errors.New(errors.CodeUnimplemented, "DLQ disabled")
	}
	var reason string
	if reasonErr != nil {
		reason = reasonErr.Error()
	}
	o := settleOutcome{kind: "dlq", reason: reason}
	d.mu.Lock()
	d.outcomes = append(d.outcomes, o)
	d.mu.Unlock()
	d.settled <- o
	return nil
}

func (d *mockDelivery) Extend(context.Context, int64) error { return nil }

func (d *mockDelivery) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.outcomes)
}

type mockPacketStream struct {
	ctx  context.Context
	pkts chan *transport.Packet
}

func (s *mockPacketStream) Context() context.Context                             { return s.ctx }
func (s *mockPacketStream) Head() transport.StreamHead                           { return transport.StreamHead{Scheme: "mq"} }
func (s *mockPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *mockPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, io.EOF
	case pkt, ok := <-s.pkts:
		if !ok {
			return nil, io.EOF
		}
		return pkt, nil
	}
}
func (s *mockPacketStream) WritePacket(context.Context, *transport.Packet) error { return nil }
func (s *mockPacketStream) WriteTrailers(message.Metadata) error                 { return nil }
func (s *mockPacketStream) Trailers() message.Metadata                           { return nil }
func (s *mockPacketStream) CloseWrite() error                                    { return nil }
func (s *mockPacketStream) Close() error                                         { return nil }

type mockMQTransport struct {
	stream   *mockPacketStream
	accepted chan struct{}
	once     sync.Once
	closed   chan struct{}
}

func newMockMQTransport(ctx context.Context) *mockMQTransport {
	return &mockMQTransport{
		stream:   &mockPacketStream{ctx: ctx, pkts: make(chan *transport.Packet, 16)},
		accepted: make(chan struct{}),
		closed:   make(chan struct{}),
	}
}

func (t *mockMQTransport) Addr() string { return "mock://orders" }
func (t *mockMQTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "packet transport only")
}
func (t *mockMQTransport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	close(t.accepted)
	onPacketStream(ctx, t.stream)
	select {
	case <-ctx.Done():
		return nil
	case <-t.closed:
		return nil
	}
}
func (t *mockMQTransport) Close(context.Context) error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

type simpleOneWayCodec struct{}

func (simpleOneWayCodec) Name() string { return "mq-json" }
func (simpleOneWayCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	method := pkt.Headers.Get("x-method")
	if method == "corrupt" {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "malformed event payload")
	}
	spec, ok := lookup.LookupOperation("events.Order", method)
	if !ok {
		return &message.Envelope{
			Service:  "events.Order",
			Method:   method,
			Pattern:  message.PatternOneWay,
			Delivery: pkt.Delivery,
		}, nil, nil
	}
	req := spec.NewRequest()
	if err := json.Unmarshal(pkt.Payload, req); err != nil {
		return nil, spec, errors.Wrap(errors.CodeInvalidArgument, "bad json", err)
	}
	return &message.Envelope{
		Service:  spec.Operation.Service,
		Method:   spec.Operation.Name,
		Pattern:  message.PatternOneWay,
		Body:     req,
		Delivery: pkt.Delivery,
	}, spec, nil
}
func (simpleOneWayCodec) EncodeResponse(context.Context, *message.Envelope, error, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return nil, nil
}
func (simpleOneWayCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return nil, nil
}
func (simpleOneWayCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return nil, nil
}

type simpleOneWayProto struct{}

func (simpleOneWayProto) Name() string                            { return "mq-json" }
func (simpleOneWayProto) Match(transport.StreamHead) bool         { return true }
func (simpleOneWayProto) NewFramer() transport.Framer             { return nil }
func (simpleOneWayProto) Codec() codec.EnvelopeCodec              { return simpleOneWayCodec{} }
func (simpleOneWayProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (simpleOneWayProto) Handshaker() protocol.Handshaker         { return nil }
func (simpleOneWayProto) ControlHandler() protocol.ControlHandler { return nil }

func TestServerOneWayAndErrorAutoSettleUnsettledDelivery(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	tr := newMockMQTransport(ctx)
	srv := server.New(
		server.WithTransports(tr),
		server.WithProtocols(simpleOneWayProto{}),
	)

	if err := server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "events.Order",
		Name:    "Created",
		Pattern: contract.PatternOneWay,
	}, func(_ context.Context, req *mqEvent) (*mqEmpty, error) {
		switch req.Mode {
		case "ok":
			return &mqEmpty{}, nil
		case "transient":
			return nil, errors.New(errors.CodeUnavailable, "db busy").WithRetryable(true)
		default:
			return nil, errors.New(errors.CodeInvalidArgument, "invalid order")
		}
	}); err != nil {
		t.Fatal(err)
	}

	manualDone := make(chan struct{}, 1)
	if err := srv.RegisterUnary(&contract.OperationSpec{
		Operation:  &contract.Operation{Service: "events.Order", Name: "Manual", Pattern: contract.PatternOneWay},
		NewRequest: func() any { return &mqEvent{} },
	}, func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
		_ = env.Delivery.Ack(ctx)
		defer func() { manualDone <- struct{}{} }()
		return nil, errors.New(errors.CodeInternal, "ignored after manual ack")
	}); err != nil {
		t.Fatal(err)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()
	<-tr.accepted

	// 1. Typed OneWay success -> auto-Ack
	d1 := newMockDelivery(false)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"Created"}},
		Payload:  []byte(`{"mode":"ok"}`),
		Delivery: d1,
	}
	if got := <-d1.settled; got.kind != "ack" {
		t.Fatalf("expected auto-ack, got %+v", got)
	}

	// 2. Typed OneWay retryable error -> auto-Nack(Requeue: true)
	d2 := newMockDelivery(false)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"Created"}},
		Payload:  []byte(`{"mode":"transient"}`),
		Delivery: d2,
	}
	if got := <-d2.settled; got.kind != "nack" || !got.requeue {
		t.Fatalf("expected auto-nack(requeue=true), got %+v", got)
	}

	// 3. Typed OneWay non-retryable error -> auto-DeadLetter
	d3 := newMockDelivery(false)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"Created"}},
		Payload:  []byte(`{"mode":"fatal"}`),
		Delivery: d3,
	}
	if got := <-d3.settled; got.kind != "dlq" {
		t.Fatalf("expected auto-dlq, got %+v", got)
	}

	// 4. Non-retryable error when DeadLetter returns UNIMPLEMENTED -> fallback Nack(Requeue: false)
	d4 := newMockDelivery(true)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"Created"}},
		Payload:  []byte(`{"mode":"fatal"}`),
		Delivery: d4,
	}
	if got := <-d4.settled; got.kind != "nack" || got.requeue {
		t.Fatalf("expected fallback nack(requeue=false), got %+v", got)
	}

	// 5. Manual Ack followed by handler error -> settled exactly once!
	d5 := newMockDelivery(false)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"Manual"}},
		Payload:  []byte(`{"mode":"manual"}`),
		Delivery: d5,
	}
	if got := <-d5.settled; got.kind != "ack" {
		t.Fatalf("expected manual ack, got %+v", got)
	}
	<-manualDone

	// 6. Decode error -> auto-DeadLetter via dispatchError (synchronizes after d5 completes too)
	d6 := newMockDelivery(false)
	tr.stream.pkts <- &transport.Packet{
		Headers:  message.Metadata{"x-method": []string{"corrupt"}},
		Payload:  []byte(`{`),
		Delivery: d6,
	}
	if got := <-d6.settled; got.kind != "dlq" {
		t.Fatalf("expected decode error auto-dlq, got %+v", got)
	}
	if d5.count() != 1 {
		t.Fatalf("expected manual delivery settled exactly once, got %d", d5.count())
	}

	cancel()
	<-serveErr
}
