package connectcodec_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/transport"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

func TestConnectErrorResponseDoesNotReflectRequestHeaders(t *testing.T) {
	t.Parallel()
	p := connectcodec.NewProtocol()
	reqEnv := &message.Envelope{Meta: message.Metadata{
		"content-type":      {"application/json"},
		"authorization":     {"Bearer secret"},
		"cookie":            {"session=abc"},
		"content-length":    {"999"},
		"content-encoding":  {"gzip"},
		"x-forwarded-for":   {"10.0.0.1"},
		"transfer-encoding": {"chunked"},
		"x-app-tag":         {"keep"},
	}}
	pkt, err := p.Codec().EncodeResponse(context.Background(), reqEnv, errors.New(errors.CodeNotFound, "nope"), nil, p.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	for _, k := range []string{"authorization", "cookie", "content-length", "content-encoding", "x-forwarded-for", "transfer-encoding"} {
		if v := pkt.Headers.Get(k); v != "" {
			t.Errorf("header %q reflected into Connect error response: %q", k, v)
		}
	}
	if pkt.Headers.Get("x-app-tag") != "keep" {
		t.Errorf("application header dropped: %+v", pkt.Headers)
	}
}

func TestConnectErrorHTTPStatusMatchesSpec(t *testing.T) {
	t.Parallel()
	p := connectcodec.NewProtocol()
	cases := map[errors.Code]string{
		errors.CodeUnimplemented:      "501",
		errors.CodeFailedPrecondition: "400",
		errors.CodeNotFound:           "404",
	}
	for code, want := range cases {
		pkt, err := p.Codec().EncodeResponse(context.Background(), &message.Envelope{Meta: message.Metadata{"content-type": {"application/json"}}}, errors.New(code, "x"), nil, p.CodecRegistry())
		if err != nil {
			t.Fatalf("EncodeResponse: %v", err)
		}
		if got := pkt.Attrs["http.status"]; got != want {
			t.Errorf("%v: http.status=%s want %s", code, got, want)
		}
	}
}

func TestConnectMalformedBodyIsInvalidArgument400(t *testing.T) {
	t.Parallel()
	p := connectcodec.NewProtocol()
	c, creg := p.Codec(), p.CodecRegistry()
	_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/test.v1.EchoService/Echo"},
		Headers: message.Metadata{"content-type": {"application/json"}},
		Payload: []byte(`{"broken":`),
	}, nil, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("malformed body: want INVALID_ARGUMENT, got %v", err)
	}
	pkt, encErr := c.EncodeResponse(t.Context(), &message.Envelope{Meta: message.Metadata{"content-type": {"application/json"}}}, err, nil, creg)
	if encErr != nil {
		t.Fatalf("EncodeResponse: %v", encErr)
	}
	if got := pkt.Attrs["http.status"]; got != "400" {
		t.Fatalf("http.status=%s want 400", got)
	}
}

func TestConnectUnknownRouteIs501(t *testing.T) {
	t.Parallel()
	p := connectcodec.NewProtocol()
	c, creg := p.Codec(), p.CodecRegistry()
	_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/nope.v1.Missing/Call"},
		Headers: message.Metadata{"content-type": {"application/json"}},
		Payload: []byte(`{}`),
	}, contract.NewRegistry(), creg)
	if errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("unknown route: want UNIMPLEMENTED, got %v", err)
	}
	pkt, encErr := c.EncodeResponse(t.Context(), &message.Envelope{Meta: message.Metadata{"content-type": {"application/json"}}}, err, nil, creg)
	if encErr != nil {
		t.Fatalf("EncodeResponse: %v", encErr)
	}
	if got := pkt.Attrs["http.status"]; got != "501" {
		t.Fatalf("http.status=%s want 501", got)
	}
}

func TestConnectResponseDoesNotEchoRequestSetCookie(t *testing.T) {
	t.Parallel()
	p := connectcodec.NewProtocol()
	reqHeaders := message.Metadata{
		"content-type": {"application/json"},
		"set-cookie":   {"evil=1; Path=/"},
	}
	ctx := transport.WithStreamHead(t.Context(), transport.StreamHead{Method: "POST", Path: "/svc.v1.S/M", Headers: reqHeaders})
	env := &message.Envelope{Meta: message.Metadata{
		"content-type": {"application/json"},
		"set-cookie":   {"evil=1; Path=/", "app=2"},
	}}
	pkt, err := p.Codec().EncodeResponse(ctx, env, errors.New(errors.CodeInternal, "x"), nil, p.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	got := pkt.Headers.Values("set-cookie")
	if len(got) != 1 || got[0] != "app=2" {
		t.Fatalf("set-cookie=%v, want only handler-set app=2", got)
	}
}

type connectStubPS struct {
	head     transport.StreamHead
	trailers message.Metadata
}

func (s *connectStubPS) Context() context.Context                              { return context.Background() }
func (s *connectStubPS) Head() transport.StreamHead                            { return s.head }
func (s *connectStubPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *connectStubPS) ReadPacket(context.Context) (*transport.Packet, error) { return nil, io.EOF }
func (s *connectStubPS) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *connectStubPS) Trailers() message.Metadata                            { return s.trailers.Clone() }
func (s *connectStubPS) WriteTrailers(md message.Metadata) error               { s.trailers = md.Clone(); return nil }
func (s *connectStubPS) CloseWrite() error                                     { return nil }
func (s *connectStubPS) Close() error                                          { return nil }

func TestConnectMethodsVaryTrailersAndErrorHardening(t *testing.T) {
	t.Parallel()

	echoOp, _, srvStreamOp, _, _ := makeSpecs()
	reg := contract.NewRegistry()
	_ = reg.Register(echoOp)
	_ = reg.Register(srvStreamOp)

	p := connectcodec.NewProtocol()
	c, creg := p.Codec(), p.CodecRegistry()

	// 1. Reject HTTP methods other than POST and GET with CodeUnimplemented & HTTP 405.
	for _, method := range []string{"PUT", "DELETE", "PATCH"} {
		_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
			Attrs:   map[string]string{"http.method": method, "http.path": "/test.v1.EchoService/Echo"},
			Headers: message.Metadata{"content-type": {"application/json"}},
			Payload: []byte(`{}`),
		}, reg, creg)
		if errors.CodeOf(err) != errors.CodeUnimplemented {
			t.Fatalf("%s: expected CodeUnimplemented, got %v", method, err)
		}
		ctx := transport.WithStreamHead(t.Context(), transport.StreamHead{Method: method, Path: "/test.v1.EchoService/Echo"})
		errPkt, encErr := c.EncodeResponse(ctx, &message.Envelope{}, err, echoOp, creg)
		if encErr != nil {
			t.Fatalf("EncodeResponse(%s): %v", method, encErr)
		}
		if errPkt.Attrs["http.status"] != "405" || errPkt.Headers.Get("allow") == "" {
			t.Fatalf("%s: expected HTTP 405 with Allow header, got status=%s hdrs=%v", method, errPkt.Attrs["http.status"], errPkt.Headers)
		}
	}

	// 2. Reject GET on streaming operations.
	streamGetPS := &connectStubPS{
		head: transport.StreamHead{
			Method: "GET",
			Path:   "/test.v1.EchoService/ServerStream",
			Query:  map[string][]string{"connect": {"v1"}, "encoding": {"json"}, "message": {"{}"}},
		},
	}
	if shr, ok := c.(codec.StreamHeadResolver); ok {
		if _, _, err := shr.ResolveStreamHead(t.Context(), streamGetPS, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
			t.Fatalf("ResolveStreamHead GET on streaming: want CodeUnimplemented, got %v", err)
		}
	}
	if _, _, err := c.DecodeRequest(t.Context(), streamGetPS, &transport.Packet{}, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("DecodeRequest GET on streaming: want CodeUnimplemented, got %v", err)
	}

	// 3. Vary: Accept-Encoding on Unary GET responses.
	getCtx := transport.WithStreamHead(t.Context(), transport.StreamHead{
		Method: "GET",
		Path:   "/test.v1.EchoService/Echo",
		Query:  map[string][]string{"connect": {"v1"}, "encoding": {"json"}},
	})
	getRespPkt, err := c.EncodeResponse(getCtx, &message.Envelope{Body: &echoMsg{Message: "ok"}}, nil, echoOp, creg)
	if err != nil {
		t.Fatalf("EncodeResponse Unary GET: %v", err)
	}
	if getRespPkt.Headers.Get("vary") != "Accept-Encoding" {
		t.Fatalf("expected Vary: Accept-Encoding on Unary GET response, got %q", getRespPkt.Headers.Get("vary"))
	}

	// 4. EndStreamResponse.Metadata <-> ps.Trailers() round-trip.
	srvPS := &connectStubPS{
		head:     transport.StreamHead{Headers: message.Metadata{"content-type": {"application/connect+json"}}},
		trailers: message.Metadata{"x-trailer-tag": {"t1", "t2"}},
	}
	endPkt, err := c.(codec.StreamFinalizer).EncodeStreamEnd(t.Context(), srvPS, true, nil, srvStreamOp, creg)
	if err != nil {
		t.Fatalf("EncodeStreamEnd: %v", err)
	}
	cliPS := &connectStubPS{
		head: transport.StreamHead{
			Headers: message.Metadata{"content-type": {"application/connect+json"}},
			Attrs:   map[string]string{"http.status": "200"},
		},
	}
	if _, err := c.DecodeResponse(t.Context(), cliPS, endPkt, srvStreamOp, creg); err != io.EOF {
		t.Fatalf("expected io.EOF from EndStreamResponse, got %v", err)
	}
	if got := cliPS.Trailers().Values("x-trailer-tag"); len(got) != 2 || got[0] != "t1" || got[1] != "t2" {
		t.Fatalf("expected trailing metadata propagated to ps.Trailers(), got %v", got)
	}

	// 5. Message-only Connect JSON error + retryable 502/503/504.
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/json"}},
		Attrs:   map[string]string{"http.status": "503"},
		Payload: []byte(`{"message":"backend overloaded"}`),
	}, echoOp, creg)
	if ae := errors.From(err); ae == nil || ae.Code != errors.CodeUnavailable || ae.Message != "backend overloaded" || !ae.Retryable {
		t.Fatalf("expected retryable CodeUnavailable with message, got %+v", ae)
	}

	// 6. Client streaming against raw non-200 / non-application/connect+* HTTP error responses.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/test.v1.EchoService/ServerStream", func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("x-err-mode") {
		case "401-json":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"missing token"}`))
		case "502-html":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>502 Bad Gateway</html>"))
		case "huge":
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write(bytes.Repeat([]byte("X"), 512))
		}
	})
	httpSrv := &http.Server{Handler: mux}
	go func() { _ = httpSrv.Serve(ln) }()
	defer httpSrv.Close()

	ct := httptransport.NewClientTransport()
	defer ct.Close(t.Context())
	cliProto := connectcodec.NewProtocol()
	cliProto.CodecRegistry().MaxRecvMsgSize = 128
	cli := client.New(
		client.WithTarget(ln.Addr().String()),
		client.WithTransport(ct),
		client.WithProtocol(cliProto),
		client.WithContracts(reg),
		client.WithSelector(&naming.Selector{}),
	)

	st401, err := cli.OpenStream(t.Context(), srvStreamOp.Operation.Service, srvStreamOp.Operation.Name, message.Metadata{"x-err-mode": {"401-json"}})
	if err != nil {
		t.Fatalf("OpenStream 401: %v", err)
	}
	_ = st401.Send(&message.Envelope{Body: &echoMsg{Message: "hi"}})
	_ = st401.CloseSend()
	_, err = st401.Recv()
	if ae := errors.From(err); ae == nil || ae.Code != errors.CodeUnauthenticated || ae.Message != "missing token" {
		t.Fatalf("expected Unauthenticated 'missing token', got %+v", ae)
	}

	st502, err := cli.OpenStream(t.Context(), srvStreamOp.Operation.Service, srvStreamOp.Operation.Name, message.Metadata{"x-err-mode": {"502-html"}})
	if err != nil {
		t.Fatalf("OpenStream 502: %v", err)
	}
	_ = st502.Send(&message.Envelope{Body: &echoMsg{Message: "hi"}})
	_ = st502.CloseSend()
	_, err = st502.Recv()
	if ae := errors.From(err); ae == nil || ae.Code != errors.CodeUnavailable || !ae.Retryable {
		t.Fatalf("expected retryable CodeUnavailable on 502 HTML stream error, got %+v", ae)
	}

	stHuge, err := cli.OpenStream(t.Context(), srvStreamOp.Operation.Service, srvStreamOp.Operation.Name, message.Metadata{"x-err-mode": {"huge"}})
	if err != nil {
		t.Fatalf("OpenStream huge: %v", err)
	}
	_ = stHuge.Send(&message.Envelope{Body: &echoMsg{Message: "hi"}})
	_ = stHuge.CloseSend()
	_, err = stHuge.Recv()
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized raw HTTP error, got %v", err)
	}
}
