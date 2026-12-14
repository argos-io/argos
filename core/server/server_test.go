package server_test

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type drainCodec struct{}

func (drainCodec) Name() string { return "drain-codec" }
func (drainCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var m map[string]string
	_ = json.Unmarshal(pkt.Payload, &m)
	spec, _ := lookup.LookupOperation(m["s"], m["m"])
	return &message.Envelope{Service: m["s"], Method: m["m"], Pattern: message.PatternUnary}, spec, nil
}
func (drainCodec) EncodeResponse(_ context.Context, env *message.Envelope, err error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{Payload: []byte(`{"ok":true}`)}, nil
}
func (drainCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (drainCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type drainProto struct{}

func (drainProto) Name() string                           { return "drain" }
func (drainProto) Match(transport.StreamHead) bool        { return true }
func (drainProto) NewFramer() transport.Framer            { return envelope5.Framer{} }
func (drainProto) Codec() codec.EnvelopeCodec             { return drainCodec{} }
func (drainProto) CodecRegistry() *codec.Registry         { return codec.NewRegistry() }
func (drainProto) Handshaker() protocol.Handshaker        { return nil }
func (drainProto) ControlHandler() protocol.ControlHandler { return nil }

type chanServerTransport struct {
	accept chan transport.PacketStream
	closed chan struct{}
	once   sync.Once
}

func newChanServerTransport() *chanServerTransport {
	return &chanServerTransport{
		accept: make(chan transport.PacketStream, 4),
		closed: make(chan struct{}),
	}
}

func (c *chanServerTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "packet only")
}

func (c *chanServerTransport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case ps := <-c.accept:
			wg.Add(1)
			go func(s transport.PacketStream) {
				defer wg.Done()
				onPacketStream(ctx, s)
			}(ps)
		case <-c.closed:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

func (c *chanServerTransport) Addr() string { return "chan://drain" }
func (c *chanServerTransport) Close(context.Context) error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

type mockPS struct {
	ctx  context.Context
	in   chan *transport.Packet
	out  chan *transport.Packet
	done chan struct{}
	once sync.Once
}

func (m *mockPS) Context() context.Context                         { return m.ctx }
func (m *mockPS) Head() transport.StreamHead                       { return transport.StreamHead{Scheme: "chan"} }
func (m *mockPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (m *mockPS) Trailers() message.Metadata                       { return nil }
func (m *mockPS) WriteTrailers(message.Metadata) error             { return nil }
func (m *mockPS) CloseWrite() error                                { return nil }
func (m *mockPS) Close() error {
	m.once.Do(func() { close(m.done) })
	return nil
}
func (m *mockPS) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case p := <-m.in:
		return p, nil
	case <-m.done:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, io.EOF
	}
}
func (m *mockPS) WritePacket(_ context.Context, pkt *transport.Packet) error {
	select {
	case m.out <- pkt:
		return nil
	case <-m.done:
		return io.ErrClosedPipe
	}
}

func TestServerDrainWaitsInFlightAndTimesOutDeterministically(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		srv := server.New(
			server.WithTransports(tr),
			server.WithProtocols(drainProto{}),
		)

		entered := make(chan struct{})
		release := make(chan struct{})
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Hold", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			close(entered)
			<-release
			return &message.Envelope{}, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{
			ctx:  ctx,
			in:   make(chan *transport.Packet, 2),
			out:  make(chan *transport.Packet, 2),
			done: make(chan struct{}),
		}
		tr.accept <- ps
		ps.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"Hold"}`)}
		<-entered

		// Drain with tight timeout must return CodeDeadlineExceeded once virtual clock hits 100ms.
		drainCtx, drainCancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		err := srv.Drain(drainCtx)
		drainCancel()
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected CodeDeadlineExceeded on stuck drain, got %v", err)
		}

		// Now release handler & close stream so subsequent Drain finishes cleanly.
		close(release)
		select {
		case <-ps.out:
		case <-time.After(time.Second):
			t.Fatalf("expected response packet after release")
		}
		_ = ps.Close()
		cancel()

		if err := srv.Drain(t.Context()); err != nil {
			t.Fatalf("expected clean second Drain, got %v", err)
		}
	})
}
