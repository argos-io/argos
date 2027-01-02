package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/mcp"
	"github.com/argos-io/argos/plugin/framer/ndjson"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	"github.com/argos-io/argos/plugin/transport/stdio"
)

type fixedProto struct {
	name string
	reg  *codec.Registry
}

func (f *fixedProto) Name() string                      { return f.name }
func (f *fixedProto) Match(transport.StreamHead) bool   { return true }
func (f *fixedProto) NewFramer() transport.Framer       { return nil }
func (f *fixedProto) Handshaker() protocol.Handshaker   { return nil }
func (f *fixedProto) ControlHandler() protocol.ControlHandler { return nil }
func (f *fixedProto) CodecRegistry() *codec.Registry    { return f.reg }
func (f *fixedProto) Codec() codec.EnvelopeCodec        { return directLookupCodec{} }

type directLookupCodec struct{}

func (directLookupCodec) Name() string { return "direct" }
func (directLookupCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	svc := pkt.Attrs["svc"]
	meth := pkt.Attrs["meth"]
	spec, _ := lookup.LookupOperation(svc, meth)
	return &message.Envelope{Service: svc, Method: meth, Pattern: message.PatternUnary}, spec, nil
}
func (directLookupCodec) EncodeResponse(_ context.Context, _ *message.Envelope, respErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	code := "OK"
	if respErr != nil {
		code = errors.CodeOf(respErr).String()
	}
	return &transport.Packet{Attrs: map[string]string{"err_code": code}}, nil
}
func (directLookupCodec) EncodeRequest(context.Context, *message.Envelope, *contract.OperationSpec, *codec.Registry) (*transport.Packet, error) {
	return nil, nil
}
func (directLookupCodec) DecodeResponse(context.Context, transport.PacketStream, *transport.Packet, *contract.OperationSpec, *codec.Registry) (*message.Envelope, error) {
	return nil, nil
}

func TestMCPInternalProtocolGuard(t *testing.T) {
	t.Parallel()

	mcpProto := mcp.NewStreamableHTTPProtocol()
	fakeTr := &chanStreamTransport{ch: make(chan *inMemStream, 8)}
	fakeProto := &fixedProto{name: "httpjson", reg: codec.NewRegistry()}

	srv := server.New(server.WithTransports(fakeTr), server.WithProtocols(fakeProto))
	mcpProto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	ops := []string{
		"initialize",
		"session/delete",
		"notifications/initialized",
		mcp.CancelledNotificationMethod,
		"client/response",
		"tools/list",
		"ping",
		"notifications/stream",
	}
	for _, name := range ops {
		st := &inMemStream{
			head: transport.StreamHead{Method: http.MethodPost, Path: "/_mcp/" + name},
			req:  &transport.Packet{Attrs: map[string]string{"svc": mcp.InternalService, "meth": name}},
			resp: make(chan *transport.Packet, 1),
		}
		fakeTr.ch <- st
		resp := <-st.resp
		if resp.Attrs["err_code"] != errors.CodePermissionDenied.String() {
			t.Errorf("_mcp/%s on protocol httpjson: got code=%q, want PERMISSION_DENIED", name, resp.Attrs["err_code"])
		}
	}
}

func TestMCPHTTP415ResponseFrameDuplicateInitAndOriginPolicy(t *testing.T) {
	t.Parallel()

	url := startMCPHTTP(t)

	// 1. POST /mcp without Content-Type or with text/plain -> HTTP 415.
	for _, ct := range []string{"", "text/plain"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		if err != nil {
			t.Fatal(err)
		}
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnsupportedMediaType {
			t.Fatalf("POST /mcp Content-Type=%q: status=%d, want 415", ct, resp.StatusCode)
		}
	}

	// +json media type is accepted.
	resp, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, map[string]string{
		"Content-Type": "application/json-rpc+json; charset=utf-8",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp +json status=%d, want 200", resp.StatusCode)
	}

	// 2. Client JSON-RPC response frames (result and error) return 202 Accepted with empty body.
	for _, frame := range []string{
		`{"jsonrpc":"2.0","id":"r1","result":{"ok":true}}`,
		`{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"client rejected"}}`,
	} {
		r, body := doMCPReq(t, http.MethodPost, url, frame, nil)
		if r.StatusCode != http.StatusAccepted || len(bytes.TrimSpace(body)) != 0 {
			t.Fatalf("response frame %s: status=%d body=%q, want 202 empty", frame, r.StatusCode, body)
		}
	}

	// 3. Duplicate initialize on an already-initialized session -> FAILED_PRECONDITION / -32600.
	initResp, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil)
	sid := initResp.Header.Get("Mcp-Session-Id")
	if initResp.StatusCode != http.StatusOK || sid == "" {
		t.Fatalf("initialize failed: status=%d sid=%q", initResp.StatusCode, sid)
	}
	dupResp, dupBody := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{}}`, map[string]string{
		"Mcp-Session-Id": sid,
	})
	var dupRPC struct {
		Error *struct {
			Code int            `json:"code"`
			Data map[string]any `json:"data"`
		} `json:"error"`
	}
	if err := json.Unmarshal(dupBody, &dupRPC); err != nil {
		t.Fatalf("decode dup initialize %q: %v", dupBody, err)
	}
	if dupResp.StatusCode != http.StatusOK || dupRPC.Error == nil || dupRPC.Error.Code != -32600 || dupRPC.Error.Data["code"] != errors.CodeFailedPrecondition.String() {
		t.Fatalf("duplicate initialize mismatch: status=%d body=%s", dupResp.StatusCode, dupBody)
	}

	// Unknown Mcp-Session-Id on initialize returns HTTP 404.
	unkResp, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":3,"method":"initialize","params":{}}`, map[string]string{
		"Mcp-Session-Id": "does-not-exist",
	})
	if unkResp.StatusCode != http.StatusNotFound {
		t.Fatalf("initialize with unknown session status=%d, want 404", unkResp.StatusCode)
	}

	// 4. validateOrigin: non-loopback Host enforces strict same-origin (TLS scheme + host:port).
	proto := mcp.NewStreamableHTTPProtocol()
	c := proto.Codec()
	originCases := []struct {
		name   string
		scheme string
		host   string
		origin string
		wantOK bool
	}{
		{"loopback any port", "http", "127.0.0.1:8080", "http://localhost:3000", true},
		{"loopback ipv6", "http", "[::1]:8080", "http://127.0.0.1:9999", true},
		{"loopback rejects external", "http", "localhost:8080", "https://evil.example.com", false},
		{"non-loopback http match", "http", "api.example.com:8080", "http://api.example.com:8080", true},
		{"non-loopback https match", "https", "api.example.com", "https://api.example.com", true},
		{"non-loopback h2c expects http", "h2c", "api.example.com", "http://api.example.com", true},
		{"non-loopback scheme mismatch tls", "https", "api.example.com", "http://api.example.com", false},
		{"non-loopback scheme mismatch plain", "http", "api.example.com", "https://api.example.com", false},
		{"non-loopback port mismatch", "http", "api.example.com:8080", "http://api.example.com:9090", false},
		{"non-loopback host mismatch", "http", "api.example.com", "http://evil.example.com", false},
	}
	for _, tc := range originCases {
		ps := &inMemStream{head: transport.StreamHead{
			Scheme:  tc.scheme,
			Method:  http.MethodPost,
			Path:    "/mcp",
			Headers: message.Metadata{"host": {tc.host}, "origin": {tc.origin}, "content-type": {"application/json"}},
		}}
		_, _, err := c.DecodeRequest(t.Context(), ps, &transport.Packet{
			Payload: []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`),
		}, contract.NewRegistry(), proto.CodecRegistry())
		gotOK := err == nil
		if gotOK != tc.wantOK {
			t.Errorf("%s: ok=%v want %v (err=%v)", tc.name, gotOK, tc.wantOK, err)
		}
		if !tc.wantOK && errors.CodeOf(err) != errors.CodePermissionDenied {
			t.Errorf("%s: code=%v want PermissionDenied", tc.name, errors.CodeOf(err))
		}
	}
}

func TestMCPSessionCapsAndStdioSkipsHTTPSessions(t *testing.T) {
	t.Parallel()

	// 1. Per-session SSE subscriber cap (8 succeed, 9th -> HTTP 429).
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer httpSrv.Close(context.Background())

	proto := mcp.NewStreamableHTTPProtocol()
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	proto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	url := "http://" + httpSrv.Addr() + "/mcp"
	initResp, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil)
	sid := initResp.Header.Get("Mcp-Session-Id")
	if sid == "" {
		t.Fatal("missing Mcp-Session-Id")
	}

	var streams []*http.Response
	defer func() {
		for _, r := range streams {
			_ = r.Body.Close()
		}
	}()
	for i := range 8 {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		req.Header.Set("Mcp-Session-Id", sid)
		req.Header.Set("Accept", "text/event-stream")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("SSE open %d: %v", i, err)
		}
		if r.StatusCode != http.StatusOK {
			_ = r.Body.Close()
			t.Fatalf("SSE open %d status=%d, want 200", i, r.StatusCode)
		}
		streams = append(streams, r)
	}
	req9, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req9.Header.Set("Mcp-Session-Id", sid)
	req9.Header.Set("Accept", "text/event-stream")
	r9, err := http.DefaultClient.Do(req9)
	if err != nil {
		t.Fatal(err)
	}
	_ = r9.Body.Close()
	if r9.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("9th SSE subscriber status=%d, want 429", r9.StatusCode)
	}

	// 2. Notification backlog byte cap (1 MiB across < 64 messages).
	initResp2, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{}}`, nil)
	sid2 := initResp2.Header.Get("Mcp-Session-Id")
	big := strings.Repeat("a", 300*1024)
	for i := range 3 {
		if err := proto.NotifySession(ctx, sid2, "notifications/big", map[string]string{"d": big}); err != nil {
			t.Fatalf("big notify %d failed unexpectedly: %v", i, err)
		}
	}
	if err := proto.NotifySession(ctx, sid2, "notifications/big", map[string]string{"d": big}); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted past 1 MiB backlog cap, got %v", err)
	}

	// 3. ModeStdio skips HTTP session creation on initialize.
	stdioProto := mcp.NewStdioProtocol()
	stdioSrv := server.New(server.WithProtocols(stdioProto))
	stdioProto.BindServer(stdioSrv)
	tr := &chanStreamTransport{ch: make(chan *inMemStream, 1)}
	stdioSrv2 := server.New(server.WithTransports(tr), server.WithProtocols(stdioProto))
	stdioProto.BindServer(stdioSrv2)
	sCtx, sCancel := context.WithCancel(t.Context())
	defer sCancel()
	go func() { _ = stdioSrv2.Serve(sCtx) }()

	st := &inMemStream{
		head: transport.StreamHead{Scheme: "stdio"},
		req:  &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":"1","method":"initialize","params":{}}`)},
		resp: make(chan *transport.Packet, 1),
	}
	tr.ch <- st
	respPkt := <-st.resp
	if got := respPkt.Headers.Get(mcp.HeaderMCPSessionID); got != "" {
		t.Fatalf("ModeStdio initialize must not emit Mcp-Session-Id, got %q", got)
	}
}

func TestMCPClientWireFixesAndStdioHandshakeValidation(t *testing.T) {
	t.Parallel()

	proto := mcp.NewStreamableHTTPProtocol()
	c := proto.Codec()

	// 1. isError:true with empty content still returns an error.
	toolSpec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "math.v1.Calc", Name: "Add", Pattern: contract.PatternUnary},
	}
	if _, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":"e1","result":{"isError":true,"content":[]}}`),
	}, toolSpec, proto.CodecRegistry()); err == nil {
		t.Fatal("expected error for isError:true with empty content")
	}

	// 2. Only parse CallToolResult when method is tools/call (raw_rpc must NOT unwrap CallToolResult).
	rawReqPkt, err := c.EncodeRequest(t.Context(), &message.Envelope{
		Service: "sampling",
		Method:  "createMessage",
		Meta:    message.Metadata{mcp.HeaderMCPKind: {"raw_rpc"}, mcp.HeaderJSONRPCID: {`"raw-1"`}},
		Body:    map[string]any{"prompt": "hi"},
	}, &contract.OperationSpec{
		Operation: &contract.Operation{Service: "sampling", Name: "createMessage", Pattern: contract.PatternUnary},
	}, proto.CodecRegistry())
	if err != nil {
		t.Fatal(err)
	}
	_ = rawReqPkt
	rawRespEnv, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":"raw-1","result":{"isError":true,"content":[{"type":"text","text":"literal"}]}}`),
	}, &contract.OperationSpec{
		Operation: &contract.Operation{Service: "sampling", Name: "createMessage", Pattern: contract.PatternUnary},
	}, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("raw_rpc response must not be interpreted as CallToolResult error: %v", err)
	}
	m, ok := rawRespEnv.Body.(map[string]any)
	if !ok || m["isError"] != true {
		t.Fatalf("expected raw_rpc map body preserved verbatim, got %#v", rawRespEnv.Body)
	}

	// 3. Dynamic content[0].text preserves non-JSON plain text and decodes JSON arrays.
	textEnv, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":"t1","result":{"isError":false,"content":[{"type":"text","text":"hello plain text"}]}}`),
	}, toolSpec, proto.CodecRegistry())
	if err != nil || textEnv.Body != "hello plain text" {
		t.Fatalf("expected plain text preserved, got env=%+v err=%v", textEnv, err)
	}
	arrEnv, err := c.DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":"t2","result":{"isError":false,"content":[{"type":"text","text":"[{\"n\":1},{\"n\":2}]"}]}}`),
	}, toolSpec, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("array decode failed: %v", err)
	}
	if arr, ok := arrEnv.Body.([]any); !ok || len(arr) != 2 {
		t.Fatalf("expected []any of len 2, got %#v", arrEnv.Body)
	}

	// 4. PeerClassifier distinguishes string "1" and numeric 1 (and "n:1" vs 1).
	idStr, okStr := mcp.PeerClassifier(&transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":"1","result":{}}`)})
	idNum, okNum := mcp.PeerClassifier(&transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":1,"result":{}}`)})
	idLit, okLit := mcp.PeerClassifier(&transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":"n:1","result":{}}`)})
	if !okStr || !okNum || !okLit || idStr == idNum || idNum == idLit || idStr == idLit {
		t.Fatalf("PeerClassifier id collision: str=%q num=%q lit=%q", idStr, idNum, idLit)
	}

	// 5. stdioHandshaker validates jsonrpc "2.0" and matching response ID.
	runServerHS := func(payload string) error {
		r, w := io.Pipe()
		sr, sw := io.Pipe()
		defer r.Close()
		defer w.Close()
		defer sr.Close()
		defer sw.Close()
		srvBS, _ := stdio.NewClient(r, sw).OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{Scheme: "stdio"})
		srvPS := transport.Frame(srvBS, ndjson.Framer{}, 1<<20, 1<<20)
		errCh := make(chan error, 1)
		go func() {
			_, e := mcp.NewStdioProtocol().Handshaker().ServerHandshake(t.Context(), srvPS)
			errCh <- e
		}()
		_, _ = w.Write([]byte(payload + "\n"))
		return <-errCh
	}
	if err := runServerHS(`{"jsonrpc":"1.0","id":"1","method":"initialize","params":{}}`); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("ServerHandshake must reject jsonrpc 1.0, got %v", err)
	}

	runClientHS := func(respPayload func(initID json.RawMessage) string) error {
		c2sR, c2sW := io.Pipe()
		s2cR, s2cW := io.Pipe()
		defer c2sR.Close()
		defer c2sW.Close()
		defer s2cR.Close()
		defer s2cW.Close()
		cliBS, _ := stdio.NewClient(s2cR, c2sW).OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{Scheme: "stdio"})
		cliPS := transport.Frame(cliBS, ndjson.Framer{}, 1<<20, 1<<20)
		srvBS, _ := stdio.NewClient(c2sR, s2cW).OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{Scheme: "stdio"})
		srvPS := transport.Frame(srvBS, ndjson.Framer{}, 1<<20, 1<<20)
		go func() {
			pkt, err := srvPS.ReadPacket(t.Context())
			if err != nil {
				return
			}
			var msg struct {
				ID json.RawMessage `json:"id"`
			}
			_ = json.Unmarshal(pkt.Payload, &msg)
			_, _ = s2cW.Write([]byte(respPayload(msg.ID) + "\n"))
		}()
		_, err := mcp.NewStdioProtocol().Handshaker().ClientHandshake(t.Context(), cliPS)
		return err
	}
	if err := runClientHS(func(id json.RawMessage) string {
		return `{"jsonrpc":"1.0","id":` + string(id) + `,"result":{}}`
	}); err == nil {
		t.Fatal("ClientHandshake must reject jsonrpc 1.0")
	}
	if err := runClientHS(func(json.RawMessage) string {
		return `{"jsonrpc":"2.0","id":1,"result":{}}`
	}); err == nil {
		t.Fatal("ClientHandshake must reject mismatched numeric response ID")
	}
}

type streamCountReq struct {
	Count int `json:"count"`
	Pad   int `json:"pad,omitempty"`
}

type streamItemResp struct {
	Seq  int    `json:"seq"`
	Data string `json:"data,omitempty"`
}

func TestMCPToolStreamModeCollectAdaptersAndBounds(t *testing.T) {
	t.Parallel()

	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer httpSrv.Close(context.Background())

	proto := mcp.NewStreamableHTTPProtocol()
	proto.CodecRegistry().MaxRecvMsgSize = 180

	var filterHits int
	streamFilter := pipeline.FuncInterceptor{
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				filterHits++
				return next(ctx, s)
			}
		},
	}

	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(proto),
		server.WithInterceptors(streamFilter),
	)

	makeHandler := func(ctx context.Context, s pipeline.Stream) error {
		reqEnv, err := s.Recv()
		if err != nil {
			return err
		}
		req := reqEnv.Body.(*streamCountReq)
		for i := 1; i <= req.Count; i++ {
			item := &streamItemResp{Seq: i}
			if req.Pad > 0 {
				item.Data = strings.Repeat("x", req.Pad)
			}
			if err := s.Send(&message.Envelope{Body: item}); err != nil {
				return err
			}
		}
		return nil
	}

	trueVal := true
	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "jobs.v1.Jobs",
			Name:    "CollectArray",
			Pattern: contract.PatternServerStream,
			Tool:    contract.ToolAnnotations{StreamMode: "collect_array", MaxItems: 3},
		},
		NewRequest:  func() any { return new(streamCountReq) },
		NewResponse: func() any { return new(streamItemResp) },
	}, makeHandler)
	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "jobs.v1.Jobs",
			Name:    "CollectLast",
			Pattern: contract.PatternServerStream,
			Tool:    contract.ToolAnnotations{StreamMode: "collect_last", MaxItems: 3},
		},
		NewRequest:  func() any { return new(streamCountReq) },
		NewResponse: func() any { return new(streamItemResp) },
	}, makeHandler)
	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "jobs.v1.Jobs",
			Name:    "ExposedNoMode",
			Pattern: contract.PatternServerStream,
			Tool:    contract.ToolAnnotations{Exposed: &trueVal},
		},
		NewRequest:  func() any { return new(streamCountReq) },
		NewResponse: func() any { return new(streamItemResp) },
	}, makeHandler)

	proto.BindServer(srv)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	url := "http://" + httpSrv.Addr() + "/mcp"

	// 1. tools/list includes collect_array & collect_last tools, omits ExposedNoMode.
	_, listBody := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, nil)
	if !strings.Contains(string(listBody), `"jobs.v1.Jobs.CollectArray"`) ||
		!strings.Contains(string(listBody), `"jobs.v1.Jobs.CollectLast"`) ||
		strings.Contains(string(listBody), `"jobs.v1.Jobs.ExposedNoMode"`) {
		t.Fatalf("unexpected tools/list projection: %s", listBody)
	}

	callToolAt := func(targetURL, name, args string) (isErr bool, structured json.RawMessage, text string) {
		t.Helper()
		payload := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"` + name + `","arguments":` + args + `}}`
		resp, body := doMCPReq(t, http.MethodPost, targetURL, payload, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("tools/call %s status=%d body=%s", name, resp.StatusCode, body)
		}
		var out struct {
			Result struct {
				IsError           bool            `json:"isError"`
				StructuredContent json.RawMessage `json:"structuredContent"`
				Content           []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("unmarshal %s: %v", body, err)
		}
		if len(out.Result.Content) > 0 {
			text = out.Result.Content[0].Text
		}
		return out.Result.IsError, out.Result.StructuredContent, text
	}

	// 2. collect_array with 3 items and 0 items (also verifies stream filter chain ran).
	isErr, sc, _ := callToolAt(url, "jobs.v1.Jobs.CollectArray", `{"count":3}`)
	if isErr || string(sc) != `[{"seq":1},{"seq":2},{"seq":3}]` {
		t.Fatalf("CollectArray(3): isErr=%v sc=%s", isErr, sc)
	}
	isErr, sc, _ = callToolAt(url, "jobs.v1.Jobs.CollectArray", `{"count":0}`)
	if isErr || string(sc) != `[]` {
		t.Fatalf("CollectArray(0): isErr=%v sc=%s", isErr, sc)
	}
	if filterHits < 2 {
		t.Fatalf("expected server stream filter chain to execute, hits=%d", filterHits)
	}

	// 3. collect_last with 3 items and 0 items.
	isErr, sc, _ = callToolAt(url, "jobs.v1.Jobs.CollectLast", `{"count":3}`)
	if isErr || string(sc) != `{"seq":3}` {
		t.Fatalf("CollectLast(3): isErr=%v sc=%s", isErr, sc)
	}
	isErr, sc, _ = callToolAt(url, "jobs.v1.Jobs.CollectLast", `{"count":0}`)
	if isErr || string(sc) != `{}` {
		t.Fatalf("CollectLast(0): isErr=%v sc=%s", isErr, sc)
	}

	// 4. Overflow MaxItems (4 > 3) -> isError:true RESOURCE_EXHAUSTED.
	isErr, sc, _ = callToolAt(url, "jobs.v1.Jobs.CollectArray", `{"count":4}`)
	if !isErr || !strings.Contains(string(sc), "resource_exhausted") {
		t.Fatalf("expected RESOURCE_EXHAUSTED on MaxItems overflow, got isErr=%v sc=%s", isErr, sc)
	}

	// 5. Overflow EffectiveMaxRecvSize (180 bytes cumulative across 3 * ~68 byte items) -> isError:true RESOURCE_EXHAUSTED.
	isErr, sc, _ = callToolAt(url, "jobs.v1.Jobs.CollectArray", `{"count":3,"pad":50}`)
	if !isErr || !strings.Contains(string(sc), "resource_exhausted") {
		t.Fatalf("expected RESOURCE_EXHAUSTED on byte-size overflow, got isErr=%v sc=%s", isErr, sc)
	}

	// 6. Default MaxItems (1024) enforced when Tool.MaxItems <= 0.
	httpSrv2, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer httpSrv2.Close(context.Background())
	proto2 := mcp.NewStreamableHTTPProtocol()
	srv2 := server.New(server.WithTransports(httpSrv2), server.WithProtocols(proto2))
	_ = srv2.RegisterStream(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "jobs.v1.Jobs",
			Name:    "CollectDefaultMax",
			Pattern: contract.PatternServerStream,
			Tool:    contract.ToolAnnotations{StreamMode: "collect_last"},
		},
		NewRequest:  func() any { return new(streamCountReq) },
		NewResponse: func() any { return new(streamItemResp) },
	}, makeHandler)
	proto2.BindServer(srv2)
	go func() { _ = srv2.Serve(ctx) }()

	isErr, sc, _ = callToolAt("http://"+httpSrv2.Addr()+"/mcp", "jobs.v1.Jobs.CollectDefaultMax", `{"count":1025}`)
	if !isErr || !strings.Contains(string(sc), "resource_exhausted") {
		t.Fatalf("expected RESOURCE_EXHAUSTED on default MaxItems (1024) overflow, got isErr=%v sc=%s", isErr, sc)
	}
}
