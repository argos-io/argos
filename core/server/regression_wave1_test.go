package server_test

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type errWriteCaptureCodec struct {
	mu      sync.Mutex
	lastErr error
	wrote   chan struct{}
}

func (c *errWriteCaptureCodec) Name() string { return "err-capture" }
func (c *errWriteCaptureCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, _ contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return &message.Envelope{Service: "demo.Svc", Method: "Echo", Pattern: message.PatternUnary}, nil, nil
}
func (c *errWriteCaptureCodec) EncodeResponse(_ context.Context, _ *message.Envelope, err error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	c.mu.Lock()
	c.lastErr = err
	c.mu.Unlock()
	if err != nil {
		return &transport.Packet{Payload: []byte(err.Error())}, nil
	}
	return &transport.Packet{Payload: []byte("ok")}, nil
}
func (c *errWriteCaptureCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (c *errWriteCaptureCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type errFramer struct {
	readErr error
}

func (f errFramer) Name() string                                       { return "err-framer" }
func (f errFramer) ReadPacket(io.Reader, int) (*transport.Packet, error) { return nil, f.readErr }
func (f errFramer) WritePacket(w io.Writer, pkt *transport.Packet, _ int) error {
	if pkt == nil || len(pkt.Payload) == 0 {
		return nil
	}
	_, err := w.Write(pkt.Payload)
	return err
}

type errWriteCaptureProto struct {
	c *errWriteCaptureCodec
	f transport.Framer
}

func (p errWriteCaptureProto) Name() string                            { return "err-capture" }
func (p errWriteCaptureProto) Match(transport.StreamHead) bool         { return true }
func (p errWriteCaptureProto) NewFramer() transport.Framer             { return p.f }
func (p errWriteCaptureProto) Codec() codec.EnvelopeCodec              { return p.c }
func (p errWriteCaptureProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (p errWriteCaptureProto) Handshaker() protocol.Handshaker         { return nil }
func (p errWriteCaptureProto) ControlHandler() protocol.ControlHandler { return nil }

type mockBS struct {
	ctx     context.Context
	head    transport.StreamHead
	out     bytes.Buffer
	mu      sync.Mutex
	written chan struct{}
	once    sync.Once
}

func (b *mockBS) Context() context.Context                              { return b.ctx }
func (b *mockBS) Head() transport.StreamHead                            { return b.head.Clone() }
func (b *mockBS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (b *mockBS) Reader() io.Reader                                     { return bytes.NewReader(nil) }
func (b *mockBS) Writer() io.Writer                                     { return b }
func (b *mockBS) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := b.out.Write(p)
	b.once.Do(func() { close(b.written) })
	return n, err
}
func (b *mockBS) Flush() error                         { return nil }
func (b *mockBS) Trailers() message.Metadata           { return nil }
func (b *mockBS) WriteTrailers(message.Metadata) error { return nil }
func (b *mockBS) CloseWrite() error                    { return nil }
func (b *mockBS) Close() error                         { return nil }

type oneBSTransport struct {
	bs transport.ByteStream
}

func (t *oneBSTransport) Serve(ctx context.Context, onStream func(context.Context, transport.ByteStream)) error {
	onStream(ctx, t.bs)
	return nil
}
func (t *oneBSTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "byte stream only")
}
func (t *oneBSTransport) Addr() string                { return "mem" }
func (t *oneBSTransport) Close(context.Context) error { return nil }

func TestByteStreamReadErrorWritesStructuredResponse(t *testing.T) {
	t.Parallel()

	capCodec := &errWriteCaptureCodec{wrote: make(chan struct{})}
	wantErr := errors.New(errors.CodeResourceExhausted, "payload too large").WithDomain(errors.DomainProtocol)
	bs := &mockBS{
		ctx:     t.Context(),
		head:    transport.StreamHead{Path: "/demo.Svc/Echo"},
		written: make(chan struct{}),
	}
	srv := server.New(
		server.WithTransports(&oneBSTransport{bs: bs}),
		server.WithProtocols(errWriteCaptureProto{c: capCodec, f: errFramer{readErr: wantErr}}),
	)
	if err := srv.Serve(t.Context()); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	capCodec.mu.Lock()
	gotErr := capCodec.lastErr
	capCodec.mu.Unlock()
	if errors.CodeOf(gotErr) != errors.CodeResourceExhausted {
		t.Fatalf("encoded read error = %v (code %v), want ResourceExhausted", gotErr, errors.CodeOf(gotErr))
	}
	select {
	case <-bs.written:
	default:
		t.Fatal("expected structured error response bytes to be written back to ByteStream")
	}
}

type drainReleasingDelivery struct {
	released atomic.Bool
	nacked   atomic.Bool
	acked    atomic.Bool
	dlqed    atomic.Bool
}

func (d *drainReleasingDelivery) Ack(context.Context) error { d.acked.Store(true); return nil }
func (d *drainReleasingDelivery) Nack(context.Context, message.NackOptions) error {
	d.nacked.Store(true)
	return nil
}
func (d *drainReleasingDelivery) Extend(context.Context, int64) error { return nil }
func (d *drainReleasingDelivery) DeadLetter(context.Context, error) error {
	d.dlqed.Store(true)
	return nil
}
func (d *drainReleasingDelivery) ReleaseOnDrain(context.Context) error {
	d.released.Store(true)
	return nil
}

type drainSinglePS struct {
	pkt    *transport.Packet
	sent   bool
	closed chan struct{}
	once   sync.Once
}

func (p *drainSinglePS) Context() context.Context                              { return context.Background() }
func (p *drainSinglePS) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (p *drainSinglePS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (p *drainSinglePS) Trailers() message.Metadata                            { return nil }
func (p *drainSinglePS) WriteTrailers(message.Metadata) error                  { return nil }
func (p *drainSinglePS) CloseWrite() error                                     { return nil }
func (p *drainSinglePS) Close() error {
	p.once.Do(func() { close(p.closed) })
	return nil
}
func (p *drainSinglePS) WritePacket(context.Context, *transport.Packet) error { return nil }
func (p *drainSinglePS) ReadPacket(context.Context) (*transport.Packet, error) {
	if !p.sent {
		p.sent = true
		return p.pkt, nil
	}
	return nil, io.EOF
}

type drainTriggerCodec struct {
	drainCodec
	onDecode func()
}

func (c drainTriggerCodec) DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if c.onDecode != nil {
		c.onDecode()
	}
	return c.drainCodec.DecodeRequest(ctx, ps, pkt, lookup, reg)
}

type drainTriggerProto struct {
	drainProto
	codec codec.EnvelopeCodec
}

func (p drainTriggerProto) Codec() codec.EnvelopeCodec { return p.codec }

func TestDrainRejectionUsesDrainReleaser(t *testing.T) {
	t.Parallel()

	tr := newChanServerTransport()
	inDecode := make(chan struct{})
	srv := server.New(
		server.WithTransports(tr),
		server.WithProtocols(drainTriggerProto{
			codec: drainTriggerCodec{
				onDecode: func() {
					close(inDecode)
					<-tr.closed
				},
			},
		}),
	)
	if err := srv.RegisterUnary(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "demo.Svc",
		Name:    "Job",
		Pattern: contract.PatternOneWay,
	}}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		t.Error("handler must not run while draining")
		return nil, nil
	}); err != nil {
		t.Fatalf("RegisterUnary: %v", err)
	}
	deliv := &drainReleasingDelivery{}
	ps := &drainSinglePS{
		pkt:    &transport.Packet{Payload: []byte(`{"s":"demo.Svc","m":"Job"}`), Delivery: deliv},
		closed: make(chan struct{}),
	}
	tr.accept <- ps

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()

	select {
	case <-inDecode:
	case <-time.After(5 * time.Second):
		t.Fatal("DecodeRequest hook never ran")
	}

	if err := srv.Drain(t.Context()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not terminate after Drain")
	}
	if !deliv.released.Load() {
		t.Fatal("expected DrainReleaser.ReleaseOnDrain to be called")
	}
	if deliv.dlqed.Load() || deliv.acked.Load() || deliv.nacked.Load() {
		t.Fatal("unadmitted delivery must not be acked, nacked, or dead-lettered when ReleaseOnDrain succeeds")
	}
}
