package binary_test

import (
	"context"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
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
