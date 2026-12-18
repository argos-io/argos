package interop_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/argos-io/argos/core/client"
	ae "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	pb "github.com/argos-io/argos/plugin/codec/proto"
	"github.com/argos-io/argos/plugin/governance/timeout"
	ht "github.com/argos-io/argos/plugin/transport/http"
	e "github.com/argos-io/argos/test/interop/gen/echov1"
)

func TestConnectTimeoutAndHTTPResponseLimits(t *testing.T) {
	t.Parallel()
	st, err := ht.Listen("127.0.0.1:0", ht.WithProtocols(true, true, true))
	if err != nil {
		t.Fatal(err)
	}
	p := httpjson.NewProtocol()
	p.CodecRegistry().MaxSendMsgSize = 64
	srv := server.New(server.WithTransports(st), server.WithProtocols(pb.NewConnectProtocol(), p), server.WithInterceptors(timeout.ServerInterceptor(time.Minute, 0)))
	if err := e.RegisterEchoServiceServer(srv, &argosEchoImpl{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	defer func() { cancel(); srv.Drain(context.Background()); <-done }()
	base := "http://" + st.Addr() + "/echo.v1.EchoService/"
	ssCli := connect.NewClient[e.EchoRequest, e.EchoResponse](newHTTPClientH2C(), base+"ServerStream")
	ss, err := ssCli.CallServerStream(ctx, connect.NewRequest(&e.EchoRequest{Message: "s", Count: 2}))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for ss.Receive() {
		n++
	}
	if n != 2 || ss.Err() != nil {
		t.Fatalf("Connect timeout filter: count=%d err=%v", n, ss.Err())
	}
	ss.Close()
	tr := ht.NewClientTransport()
	defer tr.Close(context.Background())
	for _, reg := range []bool{false, true} {
		opts := []client.Option{client.WithTransport(tr), client.WithTarget(st.Addr()), client.WithProtocol(pb.NewConnectProtocol())}
		if reg {
			opts = append(opts, client.WithContracts(contractsFromDoc()))
		}
		s, err := e.NewEchoServiceClient(client.New(opts...)).ServerStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		send := s.Send(&message.Envelope{Body: &e.EchoRequest{Message: "s", Count: 2}})
		s.CloseSend()
		env, err := s.Recv()
		if send != nil || err != nil || env == nil {
			t.Fatalf("generated client contracts=%t send=%v recv=%v err=%v", reg, send, env != nil, err)
		}
		client.CloseStream(s)
	}
	res, err := newHTTPClientH1().Post(base+"Echo", "application/json", strings.NewReader(`{"message":"`+strings.Repeat("x", 120)+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, 1024))
	res.Body.Close()
	if res.StatusCode != 429 || err != nil {
		t.Fatalf("oversize: status=%d len=%d err=%v", res.StatusCode, len(b), err)
	}
	hc := client.New(client.WithTransport(tr), client.WithTarget(st.Addr()), client.WithProtocol(httpjson.NewProtocol()))
	r, err := e.NewEchoServiceClient(hc).Echo(ctx, &e.EchoRequest{Message: strings.Repeat("x", 120)})
	if r != nil || ae.CodeOf(err) != ae.CodeResourceExhausted {
		t.Fatalf("oversize typed response=%v err=%v", r, err)
	}
}
