package binary_test

import (
	"context"
	stdbinary "encoding/binary"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

// recordingClientTransport records every ByteStream dialed through it so the
// test can sever the shared mux connection from the client side.
type recordingClientTransport struct {
	transport.ClientTransport
	mu      sync.Mutex
	streams []transport.ByteStream
}

func (r *recordingClientTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	bs, err := r.ClientTransport.OpenByteStream(ctx, target, head)
	if err == nil {
		r.mu.Lock()
		r.streams = append(r.streams, bs)
		r.mu.Unlock()
	}
	return bs, err
}

func (r *recordingClientTransport) dials() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.streams)
}

func (r *recordingClientTransport) last() transport.ByteStream {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.streams[len(r.streams)-1]
}

func TestBinaryMuxReconnectsAfterConnectionLoss(t *testing.T) {
	t.Parallel()

	tcpSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer tcpSrv.Close(context.Background())

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := server.New(server.WithTransports(tcpSrv), server.WithProtocols(binary.NewProtocol()))
	op := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
	if err := server.RegisterTypedUnary(srv, op, func(ctx context.Context, req *echoReq) (*echoResp, error) {
		if req.Text == "block" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return &echoResp{Seq: req.Seq, Text: "ack:" + req.Text}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary failed: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	rec := &recordingClientTransport{ClientTransport: tcptransport.NewClientTransport("tcp")}
	muxTr := binary.NewMuxClientTransport(rec)
	defer muxTr.Close(context.Background())
	cli := client.New(
		client.WithTarget(tcpSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
		client.WithContracts(srv.Contracts()),
	)

	if _, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 1, Text: "a"}); err != nil {
		t.Fatalf("first call: %v", err)
	}

	// A call pending on the connection when it breaks fails with a
	// retryable UNAVAILABLE.
	errCh := make(chan error, 1)
	go func() {
		_, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 2, Text: "block"})
		errCh <- err
	}()
	<-entered
	_ = rec.last().Close()
	err = <-errCh
	close(release)
	if errors.CodeOf(err) != errors.CodeUnavailable || !errors.IsRetryable(err) {
		t.Fatalf("pending call on broken conn: want retryable UNAVAILABLE, got %v (retryable=%v)", err, errors.IsRetryable(err))
	}

	// The next call transparently redials.
	resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 3, Text: "c"})
	if err != nil {
		t.Fatalf("call after connection loss: %v", err)
	}
	if resp.Text != "ack:c" {
		t.Fatalf("unexpected response %+v", resp)
	}
	if got := rec.dials(); got != 2 {
		t.Fatalf("dials=%d, want 2 (one redial)", got)
	}
}

func TestBinaryMuxMultiTargetPooling(t *testing.T) {
	t.Parallel()

	startEcho := func(prefix string) (*tcptransport.ServerTransport, *server.Server, context.CancelFunc) {
		tr, err := tcptransport.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen(%s) failed: %v", prefix, err)
		}
		srv := server.New(server.WithTransports(tr), server.WithProtocols(binary.NewProtocol()))
		op := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
		if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *echoReq) (*echoResp, error) {
			return &echoResp{Seq: req.Seq, Text: prefix + ":" + req.Text}, nil
		}); err != nil {
			t.Fatalf("RegisterTypedUnary(%s) failed: %v", prefix, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		go func() { _ = srv.Serve(ctx) }()
		return tr, srv, cancel
	}

	trA, srvA, cancelA := startEcho("A")
	defer cancelA()
	defer trA.Close(context.Background())

	trB, srvB, cancelB := startEcho("B")
	defer cancelB()
	defer trB.Close(context.Background())

	rec := &recordingClientTransport{ClientTransport: tcptransport.NewClientTransport("tcp")}
	muxTr := binary.NewMuxClientTransport(rec)
	defer muxTr.Close(context.Background())

	muxProto := binary.NewProtocol(binary.WithMuxClient(true))
	cliA := client.New(
		client.WithTarget(trA.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(muxProto),
		client.WithContracts(srvA.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	cliB := client.New(
		client.WithTarget(trB.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(muxProto),
		client.WithContracts(srvB.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	for i := range 5 {
		rA, err := client.Call[echoReq, echoResp](t.Context(), cliA, "demo.Bin", "Echo", &echoReq{Seq: i, Text: "ping"})
		if err != nil || rA.Text != "A:ping" {
			t.Fatalf("cliA call %d: resp=%+v err=%v", i, rA, err)
		}
		rB, err := client.Call[echoReq, echoResp](t.Context(), cliB, "demo.Bin", "Echo", &echoReq{Seq: i, Text: "ping"})
		if err != nil || rB.Text != "B:ping" {
			t.Fatalf("cliB call %d: resp=%+v err=%v", i, rB, err)
		}
	}
	if got := rec.dials(); got != 2 {
		t.Fatalf("dials=%d, want 2 (one pooled connection per target)", got)
	}
}

type selectiveDialTransport struct {
	fast        *argostest.MemPipeTransport
	enteredSlow chan struct{}
	slowCanceled chan struct{}
	onceEnter   sync.Once
	onceCancel  sync.Once
}

func (s *selectiveDialTransport) IsSingleSession() bool { return false }

func (s *selectiveDialTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	if target.Address == "slow:1" {
		s.onceEnter.Do(func() { close(s.enteredSlow) })
		<-ctx.Done()
		s.onceCancel.Do(func() { close(s.slowCanceled) })
		return nil, errors.From(ctx.Err())
	}
	return s.fast.OpenByteStream(ctx, target, head)
}

func (s *selectiveDialTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "ByteStream only")
}

func (s *selectiveDialTransport) Close(ctx context.Context) error {
	return s.fast.Close(ctx)
}

func TestBinaryMuxLockFreeConcurrentDialAndCallerCtxCancel(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mp := argostest.NewMemPipeTransport()
		defer mp.Close(context.Background())

		srv := server.New(server.WithTransports(mp), server.WithProtocols(binary.NewProtocol()))
		op := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
		if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *echoReq) (*echoResp, error) {
			return &echoResp{Seq: req.Seq, Text: "fast:" + req.Text}, nil
		}); err != nil {
			t.Fatalf("RegisterTypedUnary failed: %v", err)
		}
		srvCtx, cancelSrv := context.WithCancel(t.Context())
		defer cancelSrv()
		go func() { _ = srv.Serve(srvCtx) }()

		tr := &selectiveDialTransport{
			fast:         mp,
			enteredSlow:  make(chan struct{}),
			slowCanceled: make(chan struct{}),
		}
		muxTr := binary.NewMuxClientTransport(tr)
		defer muxTr.Close(context.Background())

		// Start waiter 1 (50ms timeout) and waiter 2 (150ms timeout) against "slow:1".
		err1Ch := make(chan error, 1)
		go func() {
			ctx1, cancel1 := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel1()
			_, err := muxTr.OpenPacketStream(ctx1, transport.Target{Network: "tcp", Address: "slow:1"}, transport.StreamHead{})
			err1Ch <- err
		}()
		<-tr.enteredSlow

		err2Ch := make(chan error, 1)
		go func() {
			ctx2, cancel2 := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel2()
			_, err := muxTr.OpenPacketStream(ctx2, transport.Target{Network: "tcp", Address: "slow:1"}, transport.StreamHead{})
			err2Ch <- err
		}()
		synctest.Wait()

		// While "slow:1" is blocked in network I/O, dialing "fast:1" must NOT block on the pool mutex!
		fastCli := client.New(
			client.WithTarget("fast:1"),
			client.WithTransport(muxTr),
			client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
			client.WithContracts(srv.Contracts()),
			client.WithSelector(&naming.Selector{}),
		)
		resp, err := client.Call[echoReq, echoResp](t.Context(), fastCli, "demo.Bin", "Echo", &echoReq{Seq: 9, Text: "ok"})
		if err != nil || resp.Text != "fast:ok" {
			t.Fatalf("fast target blocked or failed while slow dial in flight: resp=%+v err=%v", resp, err)
		}

		// Waiter 1 times out at 50ms while waiter 2 keeps the dial alive until 150ms.
		if err := <-err1Ch; errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("waiter 1 err=%v, want DEADLINE_EXCEEDED", err)
		}
		select {
		case <-tr.slowCanceled:
			t.Fatalf("underlying slow dial canceled prematurely while waiter 2 still waiting")
		default:
		}

		// Once waiter 2 times out at 150ms, the underlying dialCtx is canceled immediately.
		if err := <-err2Ch; errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("waiter 2 err=%v, want DEADLINE_EXCEEDED", err)
		}
		<-tr.slowCanceled
	})
}

func TestBinaryMuxMaxSendAndMaxRecvResourceExhausted(t *testing.T) {
	t.Parallel()

	tcpSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer tcpSrv.Close(context.Background())

	srv := server.New(server.WithTransports(tcpSrv), server.WithProtocols(binary.NewProtocol()))
	op := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *echoReq) (*echoResp, error) {
		if req.Text == "expand" {
			return &echoResp{Seq: req.Seq, Text: strings.Repeat("R", 512)}, nil
		}
		return &echoResp{Seq: req.Seq, Text: req.Text}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary failed: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	muxTr := binary.NewMuxClientTransport(
		tcptransport.NewClientTransport("tcp"),
		binary.WithMuxMaxSendMsgSize(240),
		binary.WithMuxMaxRecvMsgSize(240),
	)
	defer muxTr.Close(context.Background())

	cli := client.New(
		client.WithTarget(tcpSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
		client.WithContracts(srv.Contracts()),
	)

	// Small request/response within bounds succeeds.
	if resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 1, Text: "ok"}); err != nil || resp.Text != "ok" {
		t.Fatalf("small call failed: resp=%+v err=%v", resp, err)
	}

	// Outbound frame exceeding WithMuxMaxSendMsgSize returns RESOURCE_EXHAUSTED without breaking the conn.
	if _, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 2, Text: strings.Repeat("S", 400)}); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("oversize send: got %v, want RESOURCE_EXHAUSTED", err)
	}
	if resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 3, Text: "still-ok"}); err != nil || resp.Text != "still-ok" {
		t.Fatalf("post-send-rejection call failed: resp=%+v err=%v", resp, err)
	}

	// Inbound frame exceeding WithMuxMaxRecvMsgSize returns RESOURCE_EXHAUSTED, and subsequent small call redials cleanly.
	if _, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 4, Text: "expand"}); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("oversize recv: got %v, want RESOURCE_EXHAUSTED", err)
	}
	if resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{Seq: 5, Text: "recovered"}); err != nil || resp.Text != "recovered" {
		t.Fatalf("post-recv-rejection call failed: resp=%+v err=%v", resp, err)
	}
}

func TestBinaryCodecNilGuardsAnd64BitHeaderBounds(t *testing.T) {
	t.Parallel()

	var ec binary.EnvelopeCodec
	ctx := t.Context()

	if _, err := ec.EncodeRequest(ctx, nil, nil, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("EncodeRequest(nil env): got %v, want INVALID_ARGUMENT", err)
	}
	if _, _, err := ec.DecodeRequest(ctx, nil, nil, nil, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("DecodeRequest(nil pkt): got %v, want INVALID_ARGUMENT", err)
	}
	if _, err := ec.DecodeResponse(ctx, nil, nil, nil, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("DecodeResponse(nil pkt): got %v, want INVALID_ARGUMENT", err)
	}

	// Nil registry round-trip falls back safely without panicking.
	reqPkt, err := ec.EncodeRequest(ctx, &message.Envelope{
		Service: "demo.Bin",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    &echoReq{Seq: 42, Text: "nil-reg"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("EncodeRequest(nil reg) failed: %v", err)
	}
	reqEnv, _, err := ec.DecodeRequest(ctx, nil, reqPkt, nil, nil)
	if err != nil || reqEnv.Service != "demo.Bin" || reqEnv.Method != "Echo" {
		t.Fatalf("DecodeRequest(nil reg) got env=%+v err=%v", reqEnv, err)
	}
	respPkt, err := ec.EncodeResponse(ctx, &message.Envelope{
		Service: "demo.Bin",
		Method:  "Echo",
		Pattern: message.PatternUnary,
		Body:    &echoResp{Seq: 42, Text: "ok"},
	}, nil, nil, nil)
	if err != nil {
		t.Fatalf("EncodeResponse(nil reg) failed: %v", err)
	}
	respEnv, err := ec.DecodeResponse(ctx, nil, respPkt, nil, nil)
	if err != nil || respEnv == nil {
		t.Fatalf("DecodeResponse(nil reg) got env=%+v err=%v", respEnv, err)
	}

	// ControlHandler nil PacketStream guard on Ping frame.
	pingFrame := make([]byte, 19)
	copy(pingFrame[0:4], "ARG1")
	pingFrame[4] = 1
	pingFrame[5] = binary.FramePing
	var ctrl binary.ControlHandler
	if handled, err := ctrl.HandleControl(ctx, nil, &transport.Packet{Payload: pingFrame}); !handled || errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("HandleControl(nil ps, Ping) = (%v, %v), want (true, INVALID_ARGUMENT)", handled, err)
	}

	// 64-bit safe hdrLen (0xFFFFFFFF) bounds check must reject with CodeDataLoss even when int is 32-bit.
	corrupt := make([]byte, 24)
	copy(corrupt[0:4], "ARG1")
	corrupt[4] = 1
	corrupt[5] = binary.FrameRequest
	stdbinary.BigEndian.PutUint32(corrupt[15:19], 0xFFFFFFFF)
	if _, _, err := ec.DecodeRequest(ctx, nil, &transport.Packet{Payload: corrupt}, nil, nil); errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("DecodeRequest(hdrLen=0xFFFFFFFF): got %v, want DATA_LOSS", err)
	}
}
