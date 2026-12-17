package grpccodec_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/transport"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

// stubPS is a minimal client-side PacketStream returning queued packets.
type stubPS struct {
	head     transport.StreamHead
	pkts     []*transport.Packet
	trailers message.Metadata
}

func (s *stubPS) Context() context.Context                              { return context.Background() }
func (s *stubPS) Head() transport.StreamHead                            { return s.head }
func (s *stubPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *stubPS) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *stubPS) Trailers() message.Metadata                            { return s.trailers }
func (s *stubPS) WriteTrailers(message.Metadata) error                  { return nil }
func (s *stubPS) CloseWrite() error                                     { return nil }
func (s *stubPS) Close() error                                          { return nil }
func (s *stubPS) ReadPacket(context.Context) (*transport.Packet, error) {
	if len(s.pkts) == 0 {
		return nil, io.EOF
	}
	p := s.pkts[0]
	s.pkts = s.pkts[1:]
	return p, nil
}

func TestGRPCErrorResponseDoesNotReflectRequestHeaders(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	reqEnv := &message.Envelope{Meta: message.Metadata{
		"content-type":      {"application/grpc+json"},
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
			t.Errorf("header %q reflected into gRPC error response: %q", k, v)
		}
	}
	if pkt.Headers.Get("grpc-status") != "5" {
		t.Errorf("grpc-status = %q", pkt.Headers.Get("grpc-status"))
	}
	if pkt.Headers.Get("x-app-tag") != "keep" {
		t.Errorf("application header dropped: %+v", pkt.Headers)
	}
}

func TestGRPCRequestStillForwardsAuthorization(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	pkt, err := p.Codec().EncodeRequest(context.Background(), &message.Envelope{
		Service: "s.v1.S", Method: "M",
		Meta: message.Metadata{"authorization": {"Bearer t"}, "transfer-encoding": {"chunked"}},
	}, nil, p.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if pkt.Headers.Get("authorization") != "Bearer t" {
		t.Errorf("authorization must be forwarded on requests: %+v", pkt.Headers)
	}
	if pkt.Headers.Get("transfer-encoding") != "" {
		t.Errorf("hop-by-hop header forwarded: %+v", pkt.Headers)
	}
}

func TestGRPCStatusOutOfRangeIsUnknown(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	for _, raw := range []string{"256", "17", "-1", "999999"} {
		_, err := p.Codec().DecodeResponse(context.Background(), nil, &transport.Packet{
			Headers: message.Metadata{"content-type": {"application/grpc+json"}, "grpc-status": {raw}},
			Attrs:   map[string]string{"http.status": "200"},
		}, nil, p.CodecRegistry())
		if errors.CodeOf(err) != errors.CodeUnknown {
			t.Errorf("grpc-status %q: want CodeUnknown, got %v", raw, err)
		}
	}
}

func TestGRPCUnaryRejectsExtraMessages(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	_, unarySpec, _, _, _ := makeEchoSpecs()
	body, _ := json.Marshal(echoMsg{Message: "one"})
	head := transport.StreamHead{
		Headers: message.Metadata{"content-type": {"application/grpc+json"}},
		Attrs:   map[string]string{"http.status": "200"},
	}
	ps := &stubPS{
		head:     head,
		pkts:     []*transport.Packet{{Payload: body}},
		trailers: message.Metadata{"grpc-status": {"0"}},
	}
	_, err := p.Codec().DecodeResponse(context.Background(), ps, &transport.Packet{Payload: body}, unarySpec, p.CodecRegistry())
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("want CodeInternal cardinality violation, got %v", err)
	}

	// Exactly one message + OK trailers still succeeds.
	ok := &stubPS{head: head, trailers: message.Metadata{"grpc-status": {"0"}}}
	if _, err := p.Codec().DecodeResponse(context.Background(), ok, &transport.Packet{Payload: body}, unarySpec, p.CodecRegistry()); err != nil {
		t.Fatalf("single-message unary: %v", err)
	}
}

// TestGRPCResponseDoesNotEchoRequestSetCookie verifies Set-Cookie values from
// the inbound request are never echoed while handler-set cookies propagate.
func TestGRPCResponseDoesNotEchoRequestSetCookie(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	ctx := transport.WithStreamHead(context.Background(), transport.StreamHead{Headers: message.Metadata{
		"content-type": {"application/grpc+json"},
		"set-cookie":   {"evil=1"},
	}})
	env := &message.Envelope{Meta: message.Metadata{"set-cookie": {"evil=1", "sid=handler"}}}
	pkt, err := p.Codec().EncodeResponse(ctx, env, errors.New(errors.CodeNotFound, "nope"), nil, p.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if got := pkt.Headers.Values("set-cookie"); len(got) != 1 || got[0] != "sid=handler" {
		t.Fatalf("set-cookie = %v, want only handler cookie", got)
	}
}

// TestGRPCServerUnaryRejectsSecondRequestMessage verifies the server-side
// framer/codec reject a second request message on a unary method instead of
// dispatching it as a new call, while client-streaming accepts many.
func TestGRPCServerUnaryRejectsSecondRequestMessage(t *testing.T) {
	t.Parallel()
	p := grpccodec.NewProtocol()
	reg, unarySpec, _, clientStreamSpec, _ := makeEchoSpecs()
	body, _ := json.Marshal(echoMsg{Message: "one"})
	var wire bytes.Buffer
	f := p.NewFramer()
	for range 2 {
		if err := f.WritePacket(&wire, &transport.Packet{Payload: body}, 1<<20); err != nil {
			t.Fatalf("WritePacket: %v", err)
		}
	}
	read := func(path string) []error {
		fr := p.NewFramer()
		r := bytes.NewReader(wire.Bytes())
		var errs []error
		for {
			pkt, err := fr.ReadPacket(r, 1<<20)
			if err == io.EOF {
				return errs
			}
			if err != nil {
				t.Fatalf("ReadPacket: %v", err)
			}
			pkt.Headers = message.Metadata{"content-type": {"application/grpc+json"}}
			pkt.Attrs["http.path"] = path
			_, _, derr := p.Codec().DecodeRequest(context.Background(), nil, pkt, reg, p.CodecRegistry())
			errs = append(errs, derr)
		}
	}
	unaryErrs := read("/" + unarySpec.Operation.FullMethod())
	if len(unaryErrs) != 2 || unaryErrs[0] != nil || errors.CodeOf(unaryErrs[1]) != errors.CodeInternal {
		t.Fatalf("unary: want [nil, INTERNAL], got %v", unaryErrs)
	}
	csErrs := read("/" + clientStreamSpec.Operation.FullMethod())
	if len(csErrs) != 2 || csErrs[0] != nil || csErrs[1] != nil {
		t.Fatalf("client stream: want [nil, nil], got %v", csErrs)
	}
}

func TestGRPCWebTextBase64StreamingAndResponseCT(t *testing.T) {
	t.Parallel()

	webP := grpccodec.NewProtocol(grpccodec.WithWebMode(true))
	for _, ct := range []string{"application/grpc-web-text", "application/grpc-web-text+proto", "application/grpc-web-text+json"} {
		if !webP.Match(transport.StreamHead{Headers: message.Metadata{"content-type": {ct}}}) {
			t.Fatalf("expected web protocol to match %q", ct)
		}
	}

	// Verify responseSerializerAndCT respects isWeb even when request CT was application/grpc+json.
	pkt, err := webP.Codec().EncodeResponse(
		t.Context(),
		&message.Envelope{
			Meta: message.Metadata{"content-type": {"application/grpc+json"}},
			Body: &echoMsg{Message: "web"},
		},
		nil,
		nil,
		webP.CodecRegistry(),
	)
	if err != nil {
		t.Fatalf("EncodeResponse failed: %v", err)
	}
	if got := pkt.Headers.Get("content-type"); got != "application/grpc-web+json" {
		t.Fatalf("expected application/grpc-web+json in web mode, got %q", got)
	}

	// End-to-end Unary + ServerStream over application/grpc-web-text with padded mid-stream chunks.
	srv, addr, unarySpec, srvStreamSpec, _, _, cleanup := startEchoGRPCServer(t)
	defer cleanup()

	ct := httptransport.NewClientTransport(httptransport.WithForceH2C(false))
	defer ct.Close(t.Context())
	cli := client.New(
		client.WithTarget(addr),
		client.WithTransport(ct),
		client.WithProtocol(grpccodec.NewProtocol(grpccodec.WithWebTextMode(true))),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	resp, err := cli.Invoke(t.Context(), &message.Envelope{
		Body: &echoMsg{Message: "text-ping", Count: 4},
	}, unarySpec)
	if err != nil {
		t.Fatalf("grpc-web-text Unary failed: %v", err)
	}
	if got := resp.Body.(*echoMsg); got.Message != "echo:text-ping" || got.Count != 5 {
		t.Fatalf("unexpected grpc-web-text unary response: %+v", got)
	}
	if !strings.HasPrefix(resp.Meta.Get("content-type"), "application/grpc-web-text") {
		t.Fatalf("expected application/grpc-web-text* response CT, got %q", resp.Meta.Get("content-type"))
	}

	st, err := cli.OpenStream(t.Context(), srvStreamSpec.Operation.Service, srvStreamSpec.Operation.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream grpc-web-text failed: %v", err)
	}
	if err := st.Send(&message.Envelope{Body: &echoMsg{Message: "chunked", Count: 4}}); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	_ = st.CloseSend()
	var n int
	for {
		m, rErr := st.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("grpc-web-text ServerStream Recv failed: %v", rErr)
		}
		if m.Body.(*echoMsg).Message != "chunked" {
			t.Fatalf("unexpected message: %+v", m.Body)
		}
		n++
	}
	if n != 4 {
		t.Fatalf("expected 4 streamed grpc-web-text items, got %d", n)
	}
}

func TestGRPCNon200RawErrorAndRetryableGatewayCodes(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/test.v1.EchoService/Echo", func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("x-mode") {
		case "502":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>502 Bad Gateway</html>"))
		case "503":
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("upstream unavailable"))
		case "504":
			w.WriteHeader(http.StatusGatewayTimeout)
		case "404":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("<html>not found</html>"))
		case "huge":
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write(bytes.Repeat([]byte("E"), 512))
		}
	})
	httpSrv := &http.Server{Handler: mux}
	go func() { _ = httpSrv.Serve(ln) }()
	defer httpSrv.Close()

	reg, unarySpec, _, _, _ := makeEchoSpecs()
	ct := httptransport.NewClientTransport(httptransport.WithForceH2C(false))
	defer ct.Close(t.Context())
	p := grpccodec.NewProtocol(grpccodec.WithWebMode(true))
	p.CodecRegistry().MaxRecvMsgSize = 128

	cli := client.New(
		client.WithTarget(ln.Addr().String()),
		client.WithTransport(ct),
		client.WithProtocol(p),
		client.WithContracts(reg),
		client.WithSelector(&naming.Selector{}),
	)

	for _, mode := range []string{"502", "503", "504"} {
		_, err := cli.Invoke(t.Context(), &message.Envelope{
			Meta: message.Metadata{"x-mode": {mode}},
			Body: &echoMsg{Message: "hi"},
		}, unarySpec)
		ae := errors.From(err)
		if ae == nil || ae.Code != errors.CodeUnavailable || !ae.Retryable {
			t.Fatalf("HTTP %s: expected retryable CodeUnavailable, got %+v", mode, ae)
		}
	}

	_, err = cli.Invoke(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-mode": {"404"}},
		Body: &echoMsg{Message: "hi"},
	}, unarySpec)
	if ae := errors.From(err); ae == nil || ae.Code != errors.CodeUnimplemented || ae.Retryable {
		t.Fatalf("HTTP 404: expected non-retryable CodeUnimplemented, got %+v", ae)
	}

	_, err = cli.Invoke(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-mode": {"huge"}},
		Body: &echoMsg{Message: "hi"},
	}, unarySpec)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("oversized raw HTTP error: expected CodeResourceExhausted, got %v", err)
	}
}
