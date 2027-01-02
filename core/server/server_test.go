package server_test

import (
	"context"
	"encoding/json"
	"io"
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

func (drainProto) Name() string                            { return "drain" }
func (drainProto) Match(transport.StreamHead) bool         { return true }
func (drainProto) NewFramer() transport.Framer             { return envelope5.Framer{} }
func (drainProto) Codec() codec.EnvelopeCodec              { return drainCodec{} }
func (drainProto) CodecRegistry() *codec.Registry          { return codec.NewRegistry() }
func (drainProto) Handshaker() protocol.Handshaker         { return nil }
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

func (m *mockPS) Context() context.Context                              { return m.ctx }
func (m *mockPS) Head() transport.StreamHead                            { return transport.StreamHead{Scheme: "chan"} }
func (m *mockPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (m *mockPS) Trailers() message.Metadata                            { return nil }
func (m *mockPS) WriteTrailers(message.Metadata) error                  { return nil }
func (m *mockPS) CloseWrite() error                                     { return nil }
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

		// Drain deadline force-closes every connection and cancels handler ctx.
		select {
		case <-ps.done:
		default:
			t.Fatalf("expected connection force-closed after drain deadline")
		}

		close(release)
		cancel()

		if err := srv.Drain(t.Context()); err != nil {
			t.Fatalf("expected clean second Drain, got %v", err)
		}
	})
}

func TestServerDrainClosesIdleConnections(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		srv := server.New(server.WithTransports(tr), server.WithProtocols(drainProto{}))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{ctx: t.Context(), in: make(chan *transport.Packet), out: make(chan *transport.Packet, 1), done: make(chan struct{})}
		tr.accept <- ps
		synctest.Wait()

		drainCtx, drainCancel := context.WithTimeout(t.Context(), time.Hour)
		defer drainCancel()
		start := time.Now()
		if err := srv.Drain(drainCtx); err != nil {
			t.Fatalf("Drain with only idle connections: %v", err)
		}
		if time.Since(start) != 0 {
			t.Fatalf("idle drain should not wait, took %v", time.Since(start))
		}
		select {
		case <-ps.done:
		default:
			t.Fatalf("idle connection must be force-closed by Drain")
		}
		if err := srv.Serve(ctx); errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("Serve after Drain should be refused, got %v", err)
		}
	})
}

type blockingHandshaker struct{ sawDeadline chan bool }

func (b blockingHandshaker) ServerHandshake(ctx context.Context, _ transport.PacketStream) (message.SessionView, error) {
	_, ok := ctx.Deadline()
	b.sawDeadline <- ok
	<-ctx.Done()
	return nil, ctx.Err()
}

func (blockingHandshaker) ClientHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return nil, nil
}

type handshakeProto struct {
	drainProto
	hs blockingHandshaker
}

func (p handshakeProto) Handshaker() protocol.Handshaker { return p.hs }

func TestServerHandshakeTimeoutClosesStream(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		hp := handshakeProto{hs: blockingHandshaker{sawDeadline: make(chan bool, 1)}}
		srv := server.New(
			server.WithTransports(tr),
			server.WithProtocols(hp),
			server.WithHandshakeTimeout(2*time.Second),
		)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{ctx: t.Context(), in: make(chan *transport.Packet), out: make(chan *transport.Packet, 1), done: make(chan struct{})}
		tr.accept <- ps
		if !<-hp.hs.sawDeadline {
			t.Fatalf("handshake ctx must carry the handshake deadline")
		}
		start := time.Now()
		<-ps.done
		if got := time.Since(start); got != 2*time.Second {
			t.Fatalf("stream closed after %v, want 2s handshake timeout", got)
		}
		cancel()
	})
}

func TestServerPerConnConcurrencyBackpressure(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		srv := server.New(
			server.WithTransports(tr),
			server.WithProtocols(drainProto{}),
			server.WithMaxConcurrentRequestsPerConn(2),
		)
		var entered atomic.Int32
		release := make(chan struct{})
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Hold", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			entered.Add(1)
			<-release
			return &message.Envelope{}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{ctx: t.Context(), in: make(chan *transport.Packet, 4), out: make(chan *transport.Packet, 4), done: make(chan struct{})}
		tr.accept <- ps
		for range 4 {
			ps.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"Hold"}`)}
		}
		synctest.Wait()
		if got := entered.Load(); got != 2 {
			t.Fatalf("entered = %d, want 2 (bounded)", got)
		}
		if len(ps.in) != 1 {
			// Request 3 is read and parked on the semaphore; request 4 stays unread.
			t.Fatalf("fourth request must stay unread (backpressure), queue=%d", len(ps.in))
		}
		close(release)
		synctest.Wait()
		if got := entered.Load(); got != 4 {
			t.Fatalf("entered = %d after release, want 4 (no request dropped)", got)
		}
		cancel()
		_ = ps.Close()
	})
}

type pingControl struct{ handled atomic.Int32 }

func (c *pingControl) HandleControl(_ context.Context, _ transport.PacketStream, pkt *transport.Packet) (bool, error) {
	if pkt.Attrs["ctl"] == "ping" {
		c.handled.Add(1)
		return true, nil
	}
	return false, nil
}

type controlProto struct {
	drainProto
	ctl *pingControl
}

func (p controlProto) ControlHandler() protocol.ControlHandler { return p.ctl }

func TestServerStreamRecvAppliesControlAndDemuxesUnary(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		ctl := &pingControl{}
		srv := server.New(server.WithTransports(tr), server.WithProtocols(controlProto{ctl: ctl}))

		var streamMsgs atomic.Int32
		streamDone := make(chan struct{})
		_ = srv.RegisterStream(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Chat", Pattern: contract.PatternBidiStream},
		}, func(_ context.Context, st pipeline.Stream) error {
			defer close(streamDone)
			for range 2 {
				if _, err := st.Recv(); err != nil {
					return err
				}
				streamMsgs.Add(1)
			}
			return nil
		})
		var unaryCalls atomic.Int32
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Ping", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			unaryCalls.Add(1)
			return &message.Envelope{}, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{ctx: t.Context(), in: make(chan *transport.Packet, 8), out: make(chan *transport.Packet, 8), done: make(chan struct{})}
		tr.accept <- ps
		corr := func(id string) message.Metadata { return message.Metadata{peer.HeaderCorrelationID: []string{id}} }
		ps.in <- &transport.Packet{Headers: corr("c1"), Payload: []byte(`{"s":"s","m":"Chat"}`)}
		ps.in <- &transport.Packet{Attrs: map[string]string{"ctl": "ping"}}
		ps.in <- &transport.Packet{Headers: corr("c2"), Payload: []byte(`{"s":"s","m":"Ping"}`)}
		ps.in <- &transport.Packet{Headers: corr("c1"), Payload: []byte(`{"s":"s","m":"Chat"}`)}
		<-streamDone
		synctest.Wait()

		if got := streamMsgs.Load(); got != 2 {
			t.Fatalf("stream received %d messages, want 2 (control + foreign unary must not leak)", got)
		}
		if got := ctl.handled.Load(); got != 1 {
			t.Fatalf("control frames handled = %d, want 1", got)
		}
		if got := unaryCalls.Load(); got != 1 {
			t.Fatalf("multiplexed unary calls = %d, want 1", got)
		}
		var sawC2 bool
		for len(ps.out) > 0 {
			if pkt := <-ps.out; pkt.Headers.Get(peer.HeaderCorrelationID) == "c2" {
				sawC2 = true
			}
		}
		if !sawC2 {
			t.Fatalf("expected unary response correlated to c2")
		}
		cancel()
		_ = ps.Close()
	})
}

func TestServerRecoversHandlerPanic(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		srv := server.New(server.WithTransports(tr), server.WithProtocols(drainProto{}))
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Boom", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			panic("boom")
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &mockPS{ctx: t.Context(), in: make(chan *transport.Packet, 1), out: make(chan *transport.Packet, 1), done: make(chan struct{})}
		tr.accept <- ps
		ps.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"Boom"}`)}
		select {
		case <-ps.out:
		case <-time.After(time.Second):
			t.Fatalf("expected an error response after a recovered panic")
		}
		cancel()
		_ = ps.Close()
	})
}

type brokenPS struct {
	mockPS
	broken chan struct{}
}

func (b *brokenPS) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case p := <-b.in:
		return p, nil
	case <-b.broken:
		return nil, errors.New(errors.CodeUnavailable, "connection reset")
	case <-ctx.Done():
		return nil, io.EOF
	}
}

func TestServerCancelsHandlersWhenConnectionBreaks(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tr := newChanServerTransport()
		srv := server.New(server.WithTransports(tr), server.WithProtocols(drainProto{}))
		entered := make(chan struct{})
		cancelled := make(chan struct{})
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Slow", Pattern: contract.PatternUnary},
		}, func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			close(entered)
			<-ctx.Done()
			close(cancelled)
			return nil, ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = srv.Serve(ctx) }()

		ps := &brokenPS{
			mockPS: mockPS{ctx: t.Context(), in: make(chan *transport.Packet, 1), out: make(chan *transport.Packet, 1), done: make(chan struct{})},
			broken: make(chan struct{}),
		}
		tr.accept <- ps
		ps.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"Slow"}`)}
		<-entered
		close(ps.broken)
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatalf("handler ctx must be cancelled when the connection breaks")
		}
		cancel()
		_ = ps.Close()
	})
}

type hookProto struct {
	drainProto
	closeCh   chan message.SessionView
	startCh   chan string
	finishCh  chan string
	cancelFn  atomic.Pointer[context.CancelFunc]
	encCancel atomic.Bool
}

type hookHS struct{}

func (hookHS) ServerHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return &protocol.SimpleSession{SessionID: "sess-1", ProtoName: "hook"}, nil
}
func (hookHS) ClientHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return nil, nil
}

func (p *hookProto) Handshaker() protocol.Handshaker { return hookHS{} }
func (p *hookProto) CloseSession(s message.SessionView, _ error) {
	select {
	case p.closeCh <- s:
	default:
	}
}
func (p *hookProto) StartRequest(ctx context.Context, env *message.Envelope) (context.Context, func()) {
	rctx, cancel := context.WithCancel(ctx)
	p.cancelFn.Store(&cancel)
	p.startCh <- env.Method
	return rctx, func() {
		cancel()
		p.finishCh <- env.Method
	}
}
func (p *hookProto) Codec() codec.EnvelopeCodec { return hookCodec{p: p} }

type hookCodec struct{ p *hookProto }

func (c hookCodec) Name() string { return "hook-codec" }
func (c hookCodec) DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	return drainCodec{}.DecodeRequest(ctx, ps, pkt, lookup, reg)
}
func (c hookCodec) EncodeResponse(ctx context.Context, env *message.Envelope, err error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if ctx.Err() != nil {
		c.p.encCancel.Store(true)
	}
	return drainCodec{}.EncodeResponse(ctx, env, err, spec, reg)
}
func (c hookCodec) EncodeRequest(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	return drainCodec{}.EncodeRequest(ctx, env, spec, reg)
}
func (c hookCodec) DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	return drainCodec{}.DecodeResponse(ctx, ps, pkt, spec, reg)
}

func TestServerUnregisterSessionCloserAndRequestScopeHook(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hp := &hookProto{
			closeCh:  make(chan message.SessionView, 1),
			startCh:  make(chan string, 4),
			finishCh: make(chan string, 4),
		}
		tr := newChanServerTransport()
		srv := server.New(server.WithTransports(tr), server.WithProtocols(hp))

		if srv.Unregister("s", "Missing") {
			t.Fatal("expected Unregister on missing handler to return false")
		}
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Temp", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return &message.Envelope{}, nil
		})
		if !srv.Unregister("s", "Temp") {
			t.Fatal("expected Unregister(Temp) to return true")
		}
		if _, ok := srv.Contracts().LookupOperation("s", "Temp"); ok {
			t.Fatal("Temp contract must be removed")
		}
		// Re-register succeeds.
		if err := srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "Temp", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return &message.Envelope{}, nil
		}); err != nil {
			t.Fatalf("re-register failed: %v", err)
		}

		// Register Wait handler blocked until CloseSession unblocks it.
		unblock := make(chan struct{})
		entered := make(chan struct{})
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "WaitEOF", Pattern: contract.PatternUnary},
		}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			close(entered)
			<-unblock
			return &message.Envelope{}, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			_ = srv.Serve(ctx)
		}()

		ps := &mockPS{ctx: ctx, in: make(chan *transport.Packet, 2), out: make(chan *transport.Packet, 2), done: make(chan struct{})}
		tr.accept <- ps
		ps.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"WaitEOF"}`)}
		<-entered
		if m := <-hp.startCh; m != "WaitEOF" {
			t.Fatalf("expected StartRequest(WaitEOF), got %q", m)
		}

		// Close stream (EOF) -> CloseSession must fire BEFORE connWg.Wait so we can unblock handler.
		_ = ps.Close()
		select {
		case s := <-hp.closeCh:
			if s.ID() != "sess-1" {
				t.Fatalf("unexpected session id %q", s.ID())
			}
			close(unblock)
		case <-time.After(time.Second):
			t.Fatal("CloseSession was not called before connWg.Wait on EOF")
		}
		if m := <-hp.finishCh; m != "WaitEOF" {
			t.Fatalf("expected finish(WaitEOF), got %q", m)
		}

		// RequestScopeHook cancel propagation reaches EncodeResponse.
		ps2 := &mockPS{ctx: ctx, in: make(chan *transport.Packet, 1), out: make(chan *transport.Packet, 1), done: make(chan struct{})}
		entered2 := make(chan struct{})
		_ = srv.RegisterUnary(&contract.OperationSpec{
			Operation: &contract.Operation{Service: "s", Name: "CancelMe", Pattern: contract.PatternUnary},
		}, func(hCtx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			close(entered2)
			<-hCtx.Done()
			return nil, errors.From(hCtx.Err())
		})
		tr.accept <- ps2
		ps2.in <- &transport.Packet{Payload: []byte(`{"s":"s","m":"CancelMe"}`)}
		<-entered2
		(*hp.cancelFn.Load())()
		<-ps2.out
		if !hp.encCancel.Load() {
			t.Fatal("expected cancelled handlerCtx passed to EncodeResponse")
		}
		_ = ps2.Close()
		cancel()
		_ = tr.Close(context.Background())
		<-srvDone
	})
}
