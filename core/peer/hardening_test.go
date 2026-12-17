package peer_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

type stalledHandshake struct{}

func (stalledHandshake) ServerHandshake(_ context.Context, ps transport.PacketStream) (message.SessionView, error) {
	// Reads without select on ctx to simulate a framed ByteStream blocking in Read.
	_, err := ps.ReadPacket(context.Background())
	return nil, err
}

func (stalledHandshake) ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	return stalledHandshake{}.ServerHandshake(ctx, ps)
}

type stalledHandshakeProto struct{ peerTestProto }

func (s stalledHandshakeProto) Handshaker() protocol.Handshaker { return stalledHandshake{} }

type closableBlockingPacketStream struct {
	closed chan struct{}
	once   sync.Once
}

func (c *closableBlockingPacketStream) Context() context.Context                              { return context.Background() }
func (c *closableBlockingPacketStream) Head() transport.StreamHead                            { return transport.StreamHead{Attrs: map[string]string{"remote_addr": "10.1.2.3:4000"}} }
func (c *closableBlockingPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (c *closableBlockingPacketStream) Trailers() message.Metadata                            { return nil }
func (c *closableBlockingPacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (c *closableBlockingPacketStream) CloseWrite() error                                     { return nil }
func (c *closableBlockingPacketStream) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}
func (c *closableBlockingPacketStream) ReadPacket(context.Context) (*transport.Packet, error) {
	<-c.closed
	return nil, errors.New(errors.CodeUnavailable, "closed")
}
func (c *closableBlockingPacketStream) WritePacket(context.Context, *transport.Packet) error {
	return nil
}

type burstPacketStream struct {
	total  int
	sent   int
	closed chan struct{}
	once   sync.Once
}

func (b *burstPacketStream) Context() context.Context                              { return context.Background() }
func (b *burstPacketStream) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (b *burstPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (b *burstPacketStream) Trailers() message.Metadata                            { return nil }
func (b *burstPacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (b *burstPacketStream) CloseWrite() error                                     { return nil }
func (b *burstPacketStream) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}
func (b *burstPacketStream) ReadPacket(context.Context) (*transport.Packet, error) {
	if b.sent < b.total {
		b.sent++
		return &transport.Packet{
			Headers: message.Metadata{
				peer.HeaderCorrelationID: []string{"c"},
				peer.HeaderFrameKind:     []string{peer.KindRequest},
			},
			Payload: []byte("svc/Slow"),
		}, nil
	}
	<-b.closed
	return nil, errors.New(errors.CodeCanceled, "done")
}
func (b *burstPacketStream) WritePacket(context.Context, *transport.Packet) error { return nil }

type burstCodec struct{}

func (burstCodec) Name() string { return "burst" }
func (burstCodec) DecodeRequest(context.Context, transport.PacketStream, *transport.Packet, contract.OperationLookup, *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return &message.Envelope{Service: "svc", Method: "Slow", Pattern: message.PatternUnary}, nil, nil
}
func (burstCodec) EncodeResponse(context.Context, *message.Envelope, error, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (burstCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return &transport.Packet{}, nil
}
func (burstCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return &message.Envelope{}, nil
}

type burstProto struct{}

func (burstProto) Name() string                            { return "burst" }
func (burstProto) Match(transport.StreamHead) bool         { return true }
func (burstProto) NewFramer() transport.Framer             { return nil }
func (burstProto) Codec() codec.EnvelopeCodec              { return burstCodec{} }
func (burstProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (burstProto) Handshaker() protocol.Handshaker         { return nil }
func (burstProto) ControlHandler() protocol.ControlHandler { return nil }

func TestPeerHandshakeCancelAndMaxConcurrencyBackpressureSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ps := &closableBlockingPacketStream{closed: make(chan struct{})}
		p := peer.New(ps, &stalledHandshakeProto{}, peer.WithRole(peer.RoleServer))

		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		err := p.Run(ctx)
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected stalled Peer handshake to unblock with CodeDeadlineExceeded, got %v", err)
		}

		// Verify WithMaxConcurrentRequestsPerConn bounds concurrent inbound handlers and recovers filter panics.
		bps := &burstPacketStream{total: 8, closed: make(chan struct{})}
		var active, maxActive, done atomic.Int32
		bp := peer.New(bps, burstProto{},
			peer.WithMaxConcurrentRequestsPerConn(2),
			peer.WithInboundFilters(pipeline.FilterSpec{
				Name:     "panic-on-missing",
				Priority: 100,
				Match:    pipeline.Matcher{Methods: []string{"svc/Missing"}},
				Interceptor: pipeline.HookFilter{
					Before: func(context.Context, *message.Envelope) (context.Context, error) {
						panic("inbound unimplemented filter panic")
					},
				},
			}),
		)
		if err := bp.Handle(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "svc", Name: "Slow", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			active.Add(-1)
			if done.Add(1) == 8 {
				_ = bps.Close()
			}
			return &message.Envelope{}, nil
		}); err != nil {
			t.Fatal(err)
		}

		if err := bp.Run(t.Context()); err != nil {
			t.Fatalf("bp.Run: %v", err)
		}
		if got := maxActive.Load(); got > 2 {
			t.Fatalf("peer exceeded WithMaxConcurrentRequestsPerConn(2): maxActive=%d", got)
		}
	})
}
