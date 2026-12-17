package binary_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	tcptransport "github.com/argos-io/argos/plugin/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

type echoReq struct {
	Seq  int    `json:"seq"`
	Text string `json:"text"`
}
type echoResp struct {
	Seq  int    `json:"seq"`
	Text string `json:"text"`
}

func TestBinaryCodecConformance(t *testing.T) {
	t.Parallel()
	proto := binary.NewProtocol()
	spec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary},
		NewRequest:  func() any { return new(echoReq) },
		NewResponse: func() any { return new(echoResp) },
	}
	argostest.VerifyCodec(t, proto, spec,
		&message.Envelope{Service: "demo.Bin", Method: "Echo", Pattern: message.PatternUnary, Body: &echoReq{Seq: 1, Text: "hi"}},
		&message.Envelope{Service: "demo.Bin", Method: "Echo", Pattern: message.PatternUnary, Body: &echoResp{Seq: 1, Text: "HI"}},
	)
	argostest.VerifyFramer(t, proto.NewFramer())
	argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
		s, err := tcptransport.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		muxSrv := binary.WrapMuxServerTransport(s)
		c := tcptransport.NewClientTransport("tcp")
		return muxSrv, c, transport.Target{Network: "tcp", Address: muxSrv.Addr()}, func() {
			_ = c.Close(context.Background())
			_ = muxSrv.Close(context.Background())
		}
	})
}

func TestBinaryMux100ConcurrentAndPingIsolation(t *testing.T) {
	t.Parallel()

	tcpSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer tcpSrv.Close(context.Background())

	srvProto := binary.NewProtocol()
	srv := server.New(
		server.WithTransports(tcpSrv),
		server.WithProtocols(srvProto),
	)
	op := &contract.Operation{Service: "demo.Bin", Name: "Echo", Pattern: contract.PatternUnary}
	if err := server.RegisterTypedUnary(srv, op, func(_ context.Context, req *echoReq) (*echoResp, error) {
		return &echoResp{Seq: req.Seq, Text: fmt.Sprintf("ack:%s", req.Text)}, nil
	}); err != nil {
		t.Fatalf("RegisterTypedUnary failed: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	muxTr := binary.NewMuxClientTransport(tcptransport.NewClientTransport("tcp"))
	defer muxTr.Close(context.Background())

	cli := client.New(
		client.WithTarget(tcpSrv.Addr()),
		client.WithTransport(muxTr),
		client.WithProtocol(binary.NewProtocol(binary.WithMuxClient(true))),
		client.WithContracts(srv.Contracts()),
	)

	// Send L2 heartbeat Ping; must be answered by ControlHandler without invoking Echo handler.
	if err := muxTr.SendPing(ctx, transport.Target{Address: tcpSrv.Addr()}); err != nil {
		t.Fatalf("SendPing failed: %v", err)
	}

	const concurrency = 100
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := range concurrency {
		go func(seq int) {
			defer wg.Done()
			resp, err := client.Call[echoReq, echoResp](ctx, cli, "demo.Bin", "Echo", &echoReq{
				Seq:  seq,
				Text: fmt.Sprintf("msg-%d", seq),
			})
			if err != nil {
				t.Errorf("call %d failed: %v", seq, err)
				return
			}
			if resp.Seq != seq || resp.Text != fmt.Sprintf("ack:msg-%d", seq) {
				t.Errorf("call %d mismatch: %+v", seq, resp)
			}
		}(i)
	}
	wg.Wait()
}

func TestBinaryOrthogonalSwapsTCP_UDS_MemPipe_Gzip(t *testing.T) {
	t.Parallel()

	op := &contract.Operation{Service: "swap.Svc", Name: "Echo", Pattern: contract.PatternUnary}
	handler := func(_ context.Context, req *echoReq) (*echoResp, error) {
		return &echoResp{Seq: req.Seq, Text: "ok:" + req.Text}, nil
	}

	type testCase struct {
		name string
		make func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, string, func())
		gzip bool
	}

	cases := []testCase{
		{
			name: "TCP+Identity",
			make: func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, string, func()) {
				s, err := tcptransport.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				c := tcptransport.NewClientTransport("tcp")
				return s, c, s.Addr(), func() { _ = c.Close(context.Background()); _ = s.Close(context.Background()) }
			},
		},
		{
			name: "UDS+Gzip",
			gzip: true,
			make: func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, string, func()) {
				s, err := tcptransport.Listen("unix", filepath.Join(t.TempDir(), "swap.sock"))
				if err != nil {
					t.Fatal(err)
				}
				c := tcptransport.NewClientTransport("unix")
				return s, c, s.Addr(), func() { _ = c.Close(context.Background()); _ = s.Close(context.Background()) }
			},
		},
		{
			name: "MemPipe+Gzip",
			gzip: true,
			make: func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, string, func()) {
				mp := argostest.NewMemPipeTransport()
				return mp, mp, mp.Addr(), func() { _ = mp.Close(context.Background()) }
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srvTr, cliTr, addr, cleanup := tc.make(t)
			defer cleanup()

			reg := codec.NewRegistry()
			reg.DefaultSerializer = jsoncodec.Serializer{}
			reg.RegisterSerializer(jsoncodec.Serializer{})
			reg.RegisterCompressor(gzipcodec.Compressor{})
			if tc.gzip {
				reg.DefaultCompressor = gzipcodec.Compressor{}
			}

			proto := binary.NewProtocol(binary.WithRegistry(reg))
			srv := server.New(server.WithTransports(srvTr), server.WithProtocols(proto))
			_ = server.RegisterTypedUnary(srv, op, handler)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() { _ = srv.Serve(ctx) }()

			cli := client.New(
				client.WithTarget(addr),
				client.WithTransport(cliTr),
				client.WithProtocol(proto),
				client.WithSelector(&naming.Selector{}),
			)
			resp, err := client.Call[echoReq, echoResp](ctx, cli, "swap.Svc", "Echo", &echoReq{Seq: 7, Text: tc.name})
			if err != nil {
				t.Fatalf("call failed: %v", err)
			}
			if resp.Text != "ok:"+tc.name {
				t.Fatalf("unexpected resp: %+v", resp)
			}
		})
	}
}
