package connectcodec_test

import (
	"bytes"
	"encoding/base64"
	"io"
	"net/url"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
)

func TestConnectWave3BRegressions(t *testing.T) {
	t.Parallel()

	echoOp, _, srvStreamOp, cliStreamOp, _ := makeSpecs()
	reg := contract.NewRegistry()
	_ = reg.Register(echoOp)
	_ = reg.Register(srvStreamOp)
	_ = reg.Register(cliStreamOp)

	p := connectcodec.NewProtocol()
	c := p.Codec()
	creg := p.CodecRegistry()

	// 1. Reject _mcp in ResolveStreamHead and DecodeRequest.
	mcpPS := &connectStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/_mcp/tools/list",
		Headers: message.Metadata{"content-type": {"application/json"}},
	}}
	if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), mcpPS, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("ResolveStreamHead(_mcp): want UNIMPLEMENTED, got %v", err)
	}
	if _, _, err := c.DecodeRequest(t.Context(), mcpPS, &transport.Packet{Payload: []byte(`{}`)}, reg, creg); errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("DecodeRequest(_mcp): want UNIMPLEMENTED, got %v", err)
	}

	// 2. Enforce isConnectStreamCT(ct) == isStreamingPattern(pattern) on POST.
	mismatchUnary := &connectStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/" + echoOp.Operation.FullMethod(),
		Headers: message.Metadata{"content-type": {"application/connect+json"}},
	}}
	if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), mismatchUnary, reg, creg); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("unary with stream CT: want INVALID_ARGUMENT, got %v", err)
	}
	mismatchStream := &connectStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/" + srvStreamOp.Operation.FullMethod(),
		Headers: message.Metadata{"content-type": {"application/json"}},
	}}
	if _, _, err := c.(codec.StreamHeadResolver).ResolveStreamHead(t.Context(), mismatchStream, reg, creg); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("stream with unary CT: want INVALID_ARGUMENT, got %v", err)
	}
	if _, _, err := c.DecodeRequest(t.Context(), mismatchStream, &transport.Packet{Payload: []byte(`{}`)}, reg, creg); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("DecodeRequest stream with unary CT: want INVALID_ARGUMENT, got %v", err)
	}

	// 3. Reuse ResolvedHeadFromContext in DecodeRequest.
	cachedEnv := &message.Envelope{
		Service: echoOp.Operation.Service,
		Method:  echoOp.Operation.Name,
		Pattern: message.PatternUnary,
		Meta:    message.Metadata{"x-cached": {"true"}},
	}
	rhCtx := codec.WithResolvedHead(t.Context(), cachedEnv, echoOp)
	badBinPS := &connectStubPS{head: transport.StreamHead{
		Method:  "POST",
		Path:    "/" + echoOp.Operation.FullMethod(),
		Headers: message.Metadata{"content-type": {"application/json"}, "bad-bin": {"!!!"}},
	}}
	env, spec, err := c.DecodeRequest(rhCtx, badBinPS, &transport.Packet{Payload: []byte(`{"message":"hi"}`)}, contract.NewRegistry(), creg)
	if err != nil || spec != echoOp || env.Meta.Get("x-cached") != "true" {
		t.Fatalf("expected ResolvedHead reuse, got env=%+v spec=%+v err=%v", env, spec, err)
	}

	// 4. Unary GET checks EffectiveMaxRecvSize after base64 decode and decompression.
	smallReg := *creg
	smallReg.MaxRecvMsgSize = 16
	bigRaw := `{"message":"` + strings.Repeat("a", 1024) + `"}`
	q := url.Values{
		"connect":  {"v1"},
		"encoding": {"json"},
		"base64":   {"1"},
		"message":  {base64.RawURLEncoding.EncodeToString([]byte(bigRaw))},
	}
	if _, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs: map[string]string{"http.method": "GET", "http.path": "/" + echoOp.Operation.FullMethod(), "http.query": q.Encode()},
	}, reg, &smallReg); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("GET oversized base64 payload: want RESOURCE_EXHAUSTED, got %v", err)
	}
	compBig, err := (gzipcodec.Compressor{}).Compress([]byte(bigRaw))
	if err != nil {
		t.Fatalf("Compress: %v", err)
	}
	smallReg.MaxRecvMsgSize = len(compBig) + 2 // compressed fits, decompressed exceeds
	qComp := url.Values{
		"connect":     {"v1"},
		"encoding":    {"json"},
		"base64":      {"1"},
		"compression": {"gzip"},
		"message":     {base64.RawURLEncoding.EncodeToString(compBig)},
	}
	if _, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs: map[string]string{"http.method": "GET", "http.path": "/" + echoOp.Operation.FullMethod(), "http.query": qComp.Encode()},
	}, reg, &smallReg); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("GET oversized decompressed payload (comp=%d raw=%d max=%d): want RESOURCE_EXHAUSTED, got %v", len(compBig), len(bigRaw), smallReg.MaxRecvMsgSize, err)
	}

	// 5. Compressed 0-byte FlagCompressed envelope frames run through comp.Decompress.
	_, _, err = c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Attrs:   map[string]string{"http.method": "POST", "http.path": "/" + srvStreamOp.Operation.FullMethod()},
		Headers: message.Metadata{"content-type": {"application/connect+json"}, "connect-content-encoding": {"gzip"}},
		Flags:   envelope5.FlagCompressed,
	}, reg, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("compressed 0-byte stream request: want INVALID_ARGUMENT, got %v", err)
	}
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/connect+json"}, "connect-content-encoding": {"gzip"}},
		Attrs:   map[string]string{"http.status": "200"},
		Flags:   envelope5.FlagCompressed,
	}, srvStreamOp, creg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("compressed 0-byte stream response: want INVALID_ARGUMENT, got %v", err)
	}

	// 6. Streaming cardinality checks via connectStreamFramer.
	var twoMsgs bytes.Buffer
	frW := p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": {"application/connect+json"}}})
	_ = frW.WritePacket(&twoMsgs, &transport.Packet{Payload: []byte(`{"message":"1"}`)}, 1<<20)
	_ = frW.WritePacket(&twoMsgs, &transport.Packet{Payload: []byte(`{"message":"2"}`)}, 1<<20)

	frReq := p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": {"application/connect+json"}}})
	r := bytes.NewReader(twoMsgs.Bytes())
	p1, _ := frReq.ReadPacket(r, 1<<20)
	p2, _ := frReq.ReadPacket(r, 1<<20)
	p1.Attrs["http.method"], p1.Attrs["http.path"] = "POST", "/"+srvStreamOp.Operation.FullMethod()
	p2.Attrs["http.method"], p2.Attrs["http.path"] = "POST", "/"+srvStreamOp.Operation.FullMethod()
	p1.Headers = message.Metadata{"content-type": {"application/connect+json"}}
	p2.Headers = message.Metadata{"content-type": {"application/connect+json"}}
	if _, _, err := c.DecodeRequest(t.Context(), nil, p1, reg, creg); err != nil {
		t.Fatalf("first ServerStream req: %v", err)
	}
	if _, _, err := c.DecodeRequest(t.Context(), nil, p2, reg, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("second ServerStream req: want INTERNAL, got %v", err)
	}

	frResp := p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": {"application/connect+json"}}})
	r2 := bytes.NewReader(twoMsgs.Bytes())
	rp1, _ := frResp.ReadPacket(r2, 1<<20)
	rp2, _ := frResp.ReadPacket(r2, 1<<20)
	rp1.Headers = message.Metadata{"content-type": {"application/connect+json"}}
	rp2.Headers = message.Metadata{"content-type": {"application/connect+json"}}
	rp1.Attrs["http.status"], rp2.Attrs["http.status"] = "200", "200"
	if _, err := c.DecodeResponse(t.Context(), nil, rp1, cliStreamOp, creg); err != nil {
		t.Fatalf("first ClientStream resp: %v", err)
	}
	if _, err := c.DecodeResponse(t.Context(), nil, rp2, cliStreamOp, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("second ClientStream resp: want INTERNAL, got %v", err)
	}

	var emptyEnd bytes.Buffer
	_ = frW.WritePacket(&emptyEnd, &transport.Packet{Flags: envelope5.FlagEndStream, Payload: []byte(`{}`)}, 1<<20)
	frEmpty := p.NewFramerForHead(transport.StreamHead{Headers: message.Metadata{"content-type": {"application/connect+json"}}})
	endPkt, _ := frEmpty.ReadPacket(bytes.NewReader(emptyEnd.Bytes()), 1<<20)
	endPkt.Headers = message.Metadata{"content-type": {"application/connect+json"}}
	endPkt.Attrs["http.status"] = "200"
	if _, err := c.DecodeResponse(t.Context(), nil, endPkt, cliStreamOp, creg); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("ClientStream 0-msg EOF: want INTERNAL, got %v", err)
	}
	if _, err := c.DecodeResponse(t.Context(), nil, endPkt, srvStreamOp, creg); err != io.EOF {
		t.Fatalf("ServerStream 0-msg EOF: want io.EOF, got %v", err)
	}

	// 7. Headerless application/proto Match rules.
	if !p.Match(transport.StreamHead{Method: "POST", Path: "/test.v1.Echo/Call", Headers: message.Metadata{"content-type": {"application/proto"}}}) {
		t.Fatal("expected headerless POST application/proto /svc/meth to match Connect")
	}
	for _, h := range []transport.StreamHead{
		{Method: "POST", Path: "/api/v1/users", Headers: message.Metadata{"content-type": {"application/proto"}}},
		{Method: "POST", Path: "/_mcp/call", Headers: message.Metadata{"content-type": {"application/proto"}}},
		{Method: "GET", Path: "/test.v1.Echo/Call", Headers: message.Metadata{"content-type": {"application/proto"}}},
		{Method: "POST", Path: "/test.v1.Echo/Call", Headers: message.Metadata{"content-type": {"application/grpc"}}},
	} {
		if p.Match(h) {
			t.Fatalf("unexpected Connect match for %+v", h)
		}
	}

	// 8. HTTP 409 -> CodeAborted and 412 -> CodeFailedPrecondition.
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"text/plain"}},
		Attrs:   map[string]string{"http.status": "409"},
	}, echoOp, creg)
	if errors.CodeOf(err) != errors.CodeAborted {
		t.Fatalf("HTTP 409: want ABORTED, got %v", err)
	}
	_, err = c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"text/plain"}},
		Attrs:   map[string]string{"http.status": "412"},
	}, echoOp, creg)
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("HTTP 412: want FAILED_PRECONDITION, got %v", err)
	}
}
