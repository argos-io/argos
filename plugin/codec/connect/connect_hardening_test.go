package connectcodec_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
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
