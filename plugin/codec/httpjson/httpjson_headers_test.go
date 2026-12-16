package httpjson_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

func newGzipRegistry() *codec.Registry {
	reg := codec.NewRegistry()
	reg.DefaultSerializer = jsoncodec.Serializer{}
	reg.RegisterSerializer(jsoncodec.Serializer{})
	reg.RegisterCompressor(gzipcodec.Compressor{})
	reg.DefaultCompressor = gzipcodec.Compressor{}
	return reg
}

// TestErrorResponseDoesNotReflectRequestHeaders verifies that when core
// encodes an error against the REQUEST envelope, framing/credential headers
// are not echoed back while application headers still propagate.
func TestErrorResponseDoesNotReflectRequestHeaders(t *testing.T) {
	t.Parallel()
	reqEnv := &message.Envelope{Meta: message.Metadata{
		"authorization":       {"Bearer secret"},
		"cookie":              {"session=abc"},
		"content-length":      {"12345"},
		"content-encoding":    {"gzip"},
		"host":                {"example.com"},
		"x-forwarded-for":     {"10.0.0.1"},
		"accept-encoding":     {"gzip"},
		"connection":          {"keep-alive"},
		"x-argos-deadline-ms": {"100"},
		"x-app-tag":           {"keep"},
	}}
	pkt, err := httpjson.EnvelopeCodec{}.EncodeResponse(context.Background(), reqEnv, errors.New(errors.CodeNotFound, "nope"), nil, newGzipRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	for _, k := range []string{"authorization", "cookie", "content-length", "content-encoding", "host", "x-forwarded-for", "accept-encoding", "connection", "x-argos-deadline-ms"} {
		if v := pkt.Headers.Get(k); v != "" {
			t.Errorf("header %q reflected into error response: %q", k, v)
		}
	}
	if pkt.Headers.Get("content-type") != "application/json" {
		t.Errorf("content-type = %q", pkt.Headers.Get("content-type"))
	}
	if pkt.Headers.Get("x-app-tag") != "keep" {
		t.Errorf("application header dropped: %+v", pkt.Headers)
	}
}

// TestResponseCompressionHonoursAcceptEncoding verifies the server only
// compresses when the request advertised the encoding.
func TestResponseCompressionHonoursAcceptEncoding(t *testing.T) {
	t.Parallel()
	reg := newGzipRegistry()
	env := &message.Envelope{Body: map[string]any{"ok": true}}

	cases := []struct {
		name   string
		ctx    context.Context
		wantGz bool
	}{
		{"no head", context.Background(), false},
		{"no accept-encoding", transport.WithStreamHead(context.Background(), transport.StreamHead{}), false},
		{"gzip", transport.WithStreamHead(context.Background(), transport.StreamHead{Headers: message.Metadata{"accept-encoding": {"br, gzip;q=0.5"}}}), true},
		{"gzip q=0", transport.WithStreamHead(context.Background(), transport.StreamHead{Headers: message.Metadata{"accept-encoding": {"gzip;q=0, *"}}}), false},
		{"wildcard", transport.WithStreamHead(context.Background(), transport.StreamHead{Headers: message.Metadata{"accept-encoding": {"*"}}}), true},
	}
	for _, tc := range cases {
		pkt, err := httpjson.EnvelopeCodec{}.EncodeResponse(tc.ctx, env, nil, nil, reg)
		if err != nil {
			t.Fatalf("%s: EncodeResponse: %v", tc.name, err)
		}
		gotGz := pkt.Headers.Get("content-encoding") == "gzip"
		if gotGz != tc.wantGz {
			t.Errorf("%s: compressed=%v want %v (headers %+v)", tc.name, gotGz, tc.wantGz, pkt.Headers)
		}
	}
}

func TestHTTPStatusToCodeGatewayErrors(t *testing.T) {
	t.Parallel()
	for _, st := range []int{502, 503, 504} {
		if got := httpjson.HTTPStatusToCode(st); got != errors.CodeUnavailable {
			t.Errorf("HTTPStatusToCode(%d) = %v, want Unavailable", st, got)
		}
	}
}

// TestResponseDoesNotEchoRequestSetCookie verifies Set-Cookie values that came
// from the inbound request are never echoed, while handler-set cookies are.
func TestResponseDoesNotEchoRequestSetCookie(t *testing.T) {
	t.Parallel()
	ctx := transport.WithStreamHead(context.Background(), transport.StreamHead{Headers: message.Metadata{"set-cookie": {"evil=1"}}})
	env := &message.Envelope{Meta: message.Metadata{"set-cookie": {"evil=1", "sid=handler"}}}
	pkt, err := httpjson.EnvelopeCodec{}.EncodeResponse(ctx, env, nil, nil, newGzipRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if got := pkt.Headers.Values("set-cookie"); len(got) != 1 || got[0] != "sid=handler" {
		t.Fatalf("set-cookie = %v, want only handler cookie", got)
	}
	reqOnly := &message.Envelope{Meta: message.Metadata{"set-cookie": {"evil=1"}}}
	pkt, err = httpjson.EnvelopeCodec{}.EncodeResponse(ctx, reqOnly, errors.New(errors.CodeInternal, "x"), nil, newGzipRegistry())
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if v := pkt.Headers.Get("set-cookie"); v != "" {
		t.Fatalf("request Set-Cookie reflected into error response: %q", v)
	}
}

// TestEncodeRequestHeaderHygiene verifies hop-by-hop/framing headers in
// metadata are not forwarded and Accept-Encoding reflects what the codec can
// decode (the transport runs with DisableCompression).
func TestEncodeRequestHeaderHygiene(t *testing.T) {
	t.Parallel()
	env := &message.Envelope{Service: "s", Method: "m", Body: map[string]any{"a": 1}, Meta: message.Metadata{
		"content-encoding":  {"br"},
		"content-length":    {"7"},
		"transfer-encoding": {"chunked"},
		"connection":        {"close"},
		"host":              {"evil"},
		"accept-encoding":   {"br"},
		"authorization":     {"Bearer t"},
	}}
	plain := codec.NewRegistry()
	plain.DefaultSerializer = jsoncodec.Serializer{}
	pkt, err := httpjson.EnvelopeCodec{}.EncodeRequest(context.Background(), env, nil, plain)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	for _, k := range []string{"content-encoding", "content-length", "transfer-encoding", "connection", "host"} {
		if v := pkt.Headers.Get(k); v != "" {
			t.Errorf("header %q forwarded: %q", k, v)
		}
	}
	if pkt.Headers.Get("accept-encoding") != "identity" {
		t.Errorf("accept-encoding = %q, want identity", pkt.Headers.Get("accept-encoding"))
	}
	if pkt.Headers.Get("authorization") != "Bearer t" {
		t.Errorf("authorization must be forwarded on requests")
	}
	pkt, err = httpjson.EnvelopeCodec{}.EncodeRequest(context.Background(), env, nil, newGzipRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest gzip: %v", err)
	}
	if pkt.Headers.Get("accept-encoding") != "gzip" || pkt.Headers.Get("content-encoding") != "gzip" {
		t.Errorf("gzip registry headers = %+v", pkt.Headers)
	}
}

// TestDecodeResponseUpstreamStatusMapping verifies gateway errors without an
// Argos error body are retryable UNAVAILABLE and 429 is RESOURCE_EXHAUSTED.
func TestDecodeResponseUpstreamStatusMapping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status    string
		code      errors.Code
		retryable bool
	}{
		{"502", errors.CodeUnavailable, true},
		{"503", errors.CodeUnavailable, true},
		{"504", errors.CodeUnavailable, true},
		{"429", errors.CodeResourceExhausted, false},
	}
	for _, tc := range cases {
		_, err := httpjson.EnvelopeCodec{}.DecodeResponse(context.Background(), nil, &transport.Packet{
			Headers: message.Metadata{"content-type": {"text/html"}},
			Attrs:   map[string]string{"http.status": tc.status},
			Payload: []byte("<html>bad gateway</html>"),
		}, nil, newGzipRegistry())
		ae := errors.From(err)
		if ae == nil || ae.Code != tc.code || ae.Retryable != tc.retryable {
			t.Errorf("status %s: got %v (retryable=%v), want %v (retryable=%v)", tc.status, err, ae != nil && ae.Retryable, tc.code, tc.retryable)
		}
	}
}
