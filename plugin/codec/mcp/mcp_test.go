package mcp_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	"github.com/argos-io/argos/plugin/codec/mcp"
	"github.com/argos-io/argos/plugin/framer/ndjson"
	"github.com/argos-io/argos/plugin/framer/sse"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	"github.com/argos-io/argos/plugin/transport/stdio"
	"github.com/argos-io/argos/testing/argostest"
)

type addReq struct {
	A int `json:"a"`
	B int `json:"b"`
}
type addResp struct {
	Sum int `json:"sum"`
}

func TestMCPVerifyCodecConformance(t *testing.T) {
	t.Parallel()

	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "math.v1.Calc",
			Name:    "Add",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return new(addReq) },
		NewResponse: func() any { return new(addResp) },
	}
	reqEnv := &message.Envelope{
		Service: "math.v1.Calc",
		Method:  "Add",
		Pattern: message.PatternUnary,
		Body:    &addReq{A: 7, B: 8},
	}
	respEnv := &message.Envelope{
		Service: "math.v1.Calc",
		Method:  "Add",
		Pattern: message.PatternUnary,
		Body:    &addResp{Sum: 15},
	}

	t.Run("StreamableHTTP", func(t *testing.T) {
		t.Parallel()
		p := mcp.NewStreamableHTTPProtocol()
		argostest.VerifyCodec(t, p, spec, reqEnv, respEnv)
		getFramer := p.NewFramerForHead(transport.StreamHead{Method: http.MethodGet, Path: "/mcp"})
		if getFramer.Name() != "sse" {
			t.Fatalf("NewFramerForHead(GET /mcp).Name() = %q, want sse", getFramer.Name())
		}
		argostest.VerifyFramer(t, getFramer)
	})
	t.Run("Stdio", func(t *testing.T) {
		t.Parallel()
		argostest.VerifyCodec(t, mcp.NewStdioProtocol(), spec, reqEnv, respEnv)
	})
}

func TestMCPStreamableHTTPWithRESTCoexistence(t *testing.T) {
	t.Parallel()

	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer httpSrv.Close(context.Background())

	mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("order-mcp", "1.0.0"))
	restProto := httpjson.NewProtocol()

	// Register MCP BEFORE catch-all HTTP/REST on the SAME Negotiator!
	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(mcpProto, restProto),
	)

	addOp := &contract.Operation{
		Service:     "math.v1.Calc",
		Name:        "Add",
		Description: "Add two numbers",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectReadOnly,
		Idempotent:  true,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/add"},
		InputSchema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}}}`),
	}
	hiddenOp := &contract.Operation{
		Service: "math.v1.Calc",
		Name:    "InternalReset",
		Pattern: contract.PatternUnary,
		Tool:    contract.ToolAnnotations{Hidden: true},
	}
	streamOp := &contract.Operation{
		Service: "math.v1.Calc",
		Name:    "Watch",
		Pattern: contract.PatternServerStream,
	}

	_ = server.RegisterTypedUnary(srv, addOp, func(_ context.Context, r *addReq) (*addResp, error) {
		if r.A < 0 {
			return nil, errors.New(errors.CodeInvalidArgument, "a must be >= 0").
				WithRemediation("Pass a non-negative integer for field a.")
		}
		return &addResp{Sum: r.A + r.B}, nil
	})
	_ = server.RegisterTypedUnary(srv, hiddenOp, func(_ context.Context, r *addReq) (*addResp, error) {
		return &addResp{Sum: 0}, nil
	})
	_ = srv.RegisterStream(&contract.OperationSpec{Operation: streamOp}, func(context.Context, pipeline.Stream) error {
		return nil
	})
	mcpProto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	httpCli := httptransport.NewClientTransport()
	defer httpCli.Close(context.Background())

	mcpCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(mcpProto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	// 1. initialize over POST /mcp
	initResp, err := mcpCli.InvokeDynamic(ctx, mcp.InternalService, "initialize", map[string]any{
		"protocolVersion": mcp.MCPProtocolVersion,
	})
	if err != nil {
		t.Fatalf("MCP initialize failed: %v", err)
	}
	if initResp.Meta.Get(mcp.HeaderMCPSessionID) == "" {
		t.Fatalf("expected Mcp-Session-Id header, got %+v", initResp.Meta)
	}

	// 2. tools/list only exposes Unary non-hidden tools (Add only!)
	listResp, err := mcpCli.InvokeDynamic(ctx, mcp.InternalService, "tools/list", map[string]any{})
	if err != nil {
		t.Fatalf("MCP tools/list failed: %v", err)
	}
	tools := listResp.Body.(map[string]any)["tools"].([]any)
	if len(tools) != 1 || tools[0].(map[string]any)["name"] != "math.v1.Calc.Add" {
		t.Fatalf("expected only math.v1.Calc.Add exposed, got %+v", tools)
	}

	// 3. tools/call happy path
	callResp, err := client.Call[addReq, addResp](ctx, mcpCli, addOp.Service, addOp.Name, &addReq{A: 10, B: 32})
	if err != nil || callResp.Sum != 42 {
		t.Fatalf("MCP tools/call failed: err=%v resp=%+v", err, callResp)
	}

	// 4. tools/call structured remediation error
	_, err = client.Call[addReq, addResp](ctx, mcpCli, addOp.Service, addOp.Name, &addReq{A: -1, B: 2})
	if errors.CodeOf(err) != errors.CodeInvalidArgument || errors.From(err).Remediation == "" {
		t.Fatalf("expected CodeInvalidArgument with Remediation, got %+v", err)
	}

	// 5. Same HTTP port simultaneously serves HTTP/REST /v1/add!
	restCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(restProto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	restResp, err := client.Call[addReq, addResp](ctx, restCli, addOp.Service, addOp.Name, &addReq{A: 3, B: 4})
	if err != nil || restResp.Sum != 7 {
		t.Fatalf("REST coexistence call failed: err=%v resp=%+v", err, restResp)
	}
}

func TestMCPStdioBidirectionalPeer(t *testing.T) {
	t.Parallel()

	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srvStdio := stdio.NewServer(c2sR, s2cW)
	cliStdio := stdio.NewClient(s2cR, c2sW)

	srvProto := mcp.NewStdioProtocol(mcp.WithServerInfo("stdio-srv", "1.0"))
	cliProto := mcp.NewStdioProtocol()

	srvBSCh := make(chan transport.ByteStream, 1)
	go func() {
		_ = srvStdio.Serve(ctx, func(_ context.Context, bs transport.ByteStream) {
			srvBSCh <- bs
		})
	}()

	cliBS, err := cliStdio.OpenByteStream(ctx, transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	if err != nil {
		t.Fatalf("OpenByteStream stdio failed: %v", err)
	}
	srvBS := <-srvBSCh

	srvPS := transport.Frame(srvBS, ndjson.Framer{}, 1<<20, 1<<20)
	cliPS := transport.Frame(cliBS, ndjson.Framer{}, 1<<20, 1<<20)

	srvPeer := peer.New(srvPS, srvProto, peer.WithRole(peer.RoleServer), peer.WithClassifier(mcp.PeerClassifier))
	cliPeer := peer.New(cliPS, cliProto, peer.WithRole(peer.RoleClient), peer.WithClassifier(mcp.PeerClassifier))

	calcSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "calc", Name: "Add", Pattern: contract.PatternUnary},
		NewRequest:  func() any { return new(addReq) },
		NewResponse: func() any { return new(addResp) },
	}
	_ = srvPeer.Handle(calcSpec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		r := req.Body.(*addReq)
		return &message.Envelope{Body: &addResp{Sum: r.A + r.B}}, nil
	})

	samplingSpec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "sampling", Name: "createMessage", Pattern: contract.PatternUnary},
	}
	if err := cliPeer.Handle(samplingSpec, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Meta: message.Metadata{mcp.HeaderMCPKind: []string{"raw_rpc"}, mcp.HeaderJSONRPCID: []string{req.Meta.Get(mcp.HeaderJSONRPCID)}},
			Body: map[string]any{"model": "test-llm", "content": "sampled-ok"},
		}, nil
	}); err != nil {
		t.Fatalf("cliPeer.Handle sampling failed: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = srvPeer.Run(ctx) }()
	go func() { defer wg.Done(); _ = cliPeer.Run(ctx) }()

	// Concurrent Client -> Server tools/call + Server -> Client reverse call multiplexing.
	const concurrency = 8
	var callWg sync.WaitGroup
	callWg.Add(concurrency * 2)
	for i := range concurrency {
		go func(v int) {
			defer callWg.Done()
			res1, err := cliPeer.Invoke(ctx, &message.Envelope{
				Service: "calc",
				Method:  "Add",
				Pattern: message.PatternUnary,
				Body:    &addReq{A: v, B: 100},
			}, calcSpec)
			if err != nil || res1.Body.(*addResp).Sum != v+100 {
				t.Errorf("Stdio concurrent tools/call[%d] failed: err=%v res=%+v", v, err, res1)
			}
		}(i)
		go func(v int) {
			defer callWg.Done()
			res2, err := srvPeer.Invoke(ctx, &message.Envelope{
				Service: "sampling",
				Method:  "createMessage",
				Pattern: message.PatternUnary,
				Meta:    message.Metadata{mcp.HeaderMCPKind: []string{"raw_rpc"}},
				Body:    map[string]any{"idx": v},
			}, samplingSpec)
			if err != nil || res2.Body.(map[string]any)["content"] != "sampled-ok" {
				t.Errorf("Stdio concurrent sampling[%d] failed: err=%v res=%+v", v, err, res2)
			}
		}(i)
	}
	callWg.Wait()

	cancel()
	_ = c2sW.Close()
	_ = c2sR.Close()
	_ = s2cW.Close()
	_ = s2cR.Close()
	wg.Wait()
}

type trackingSerializer struct {
	jsoncodec.Serializer
	calls int
}

func (s *trackingSerializer) Marshal(v any) ([]byte, error) {
	s.calls++
	return s.Serializer.Marshal(v)
}

func (s *trackingSerializer) Unmarshal(data []byte, v any) error {
	s.calls++
	return s.Serializer.Unmarshal(data, v)
}

func TestMCPHardening405EmptyToolsCustomNameTextFallbackOriginAndHandshakePing(t *testing.T) {
	t.Parallel()

	// 1. PUT /mcp returns 405 Method Not Allowed with Allow: GET, POST, DELETE;
	// GET /mcp validates Origin (403), Accept (406), missing Mcp-Session-Id (400), and unknown Mcp-Session-Id (404).
	url := startMCPHTTP(t)
	resp405, _ := doMCPReq(t, http.MethodPut, url, "", nil)
	if resp405.StatusCode != http.StatusMethodNotAllowed || resp405.Header.Get("Allow") != "GET, POST, DELETE" {
		t.Fatalf("PUT /mcp: status=%d Allow=%q, want 405 & GET, POST, DELETE", resp405.StatusCode, resp405.Header.Get("Allow"))
	}
	resp400, _ := doMCPReq(t, http.MethodGet, url, "", map[string]string{"Accept": "text/event-stream"})
	if resp400.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /mcp without session: status=%d, want 400", resp400.StatusCode)
	}
	resp404, _ := doMCPReq(t, http.MethodGet, url, "", map[string]string{
		"Accept":         "text/event-stream",
		"Mcp-Session-Id": "unknown-session-id",
	})
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /mcp unknown session: status=%d, want 404", resp404.StatusCode)
	}
	resp406, _ := doMCPReq(t, http.MethodGet, url, "", map[string]string{
		"Accept":         "application/json",
		"Mcp-Session-Id": "unknown-session-id",
	})
	if resp406.StatusCode != http.StatusNotAcceptable {
		t.Fatalf("GET /mcp Accept application/json: status=%d, want 406", resp406.StatusCode)
	}
	resp403, _ := doMCPReq(t, http.MethodGet, url, "", map[string]string{
		"Origin":         "https://evil.example.com",
		"Accept":         "text/event-stream",
		"Mcp-Session-Id": "unknown-session-id",
	})
	if resp403.StatusCode != http.StatusForbidden {
		t.Fatalf("GET /mcp forbidden origin: status=%d, want 403", resp403.StatusCode)
	}

	// 2. Empty ProjectTools serializes as "tools":[] instead of null.
	emptyContracts := contract.NewRegistry()
	emptyProto := mcp.NewStreamableHTTPProtocol(mcp.WithToolLookup(emptyContracts))
	toolsJSON, err := json.Marshal(map[string]any{"tools": emptyProto.ProjectTools()})
	if err != nil || string(toolsJSON) != `{"tools":[]}` {
		t.Fatalf("expected {\"tools\":[]}, got %s err=%v", toolsJSON, err)
	}

	// 3. Custom Tool.Name in EncodeRequest + WithRegistry DefaultSerializer usage.
	trk := &trackingSerializer{}
	customReg := codec.NewRegistry()
	customReg.DefaultSerializer = trk
	customProto := mcp.NewStreamableHTTPProtocol(mcp.WithRegistry(customReg))
	aliasSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "math.v1.Calc",
			Name:    "Add",
			Pattern: contract.PatternUnary,
			Tool:    contract.ToolAnnotations{Name: "calculator_add"},
		},
		NewRequest:  func() any { return new(addReq) },
		NewResponse: func() any { return new(addResp) },
	}
	reqPkt, err := customProto.Codec().EncodeRequest(t.Context(), &message.Envelope{
		Service: "math.v1.Calc",
		Method:  "Add",
		Body:    &addReq{A: 2, B: 3},
	}, aliasSpec, customProto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	var rpcReq struct {
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	if err := json.Unmarshal(reqPkt.Payload, &rpcReq); err != nil || rpcReq.Params.Name != "calculator_add" {
		t.Fatalf("expected tools/call name calculator_add, got %q (payload=%s)", rpcReq.Params.Name, reqPkt.Payload)
	}
	if trk.calls == 0 {
		t.Fatal("expected WithRegistry DefaultSerializer to be used during EncodeRequest")
	}

	// 4. DecodeResponse falls back to Content[0].Text when structuredContent is absent, and propagates unmarshal errors.
	decEnv, err := customProto.Codec().DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":1,"result":{"isError":false,"content":[{"type":"text","text":"{\"sum\":99}"}]}}`),
	}, aliasSpec, customProto.CodecRegistry())
	if err != nil || decEnv.Body.(*addResp).Sum != 99 {
		t.Fatalf("expected Content[0].Text fallback sum=99, got env=%+v err=%v", decEnv, err)
	}
	if _, err := customProto.Codec().DecodeResponse(t.Context(), nil, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":2,"result":{"isError":false,"content":[{"type":"text","text":"{corrupt"}]}}`),
	}, aliasSpec, customProto.CodecRegistry()); err == nil {
		t.Fatal("expected unmarshal error from corrupt Content[0].Text")
	}

	// 5. Wildcard-bind DNS-rebinding protection via remote_addr loopback check.
	rebindPS := &inMemStream{
		head: transport.StreamHead{
			Method:  "POST",
			Path:    "/mcp",
			Headers: message.Metadata{"host": {"rebind.attacker.example:8080"}, "origin": {"https://rebind.attacker.example"}},
			Attrs:   map[string]string{"local_addr": "0.0.0.0:8080", "remote_addr": "127.0.0.1:51234"},
		},
	}
	_, _, err = customProto.Codec().DecodeRequest(t.Context(), rebindPS, &transport.Packet{
		Payload: []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`),
	}, emptyContracts, customProto.CodecRegistry())
	if errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected CodePermissionDenied for non-local Origin from loopback remote_addr, got %v", err)
	}

	// 6. Pre-initialized ping handling in stdioHandshaker.
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	defer c2sR.Close()
	defer c2sW.Close()
	defer s2cR.Close()
	defer s2cW.Close()

	srvBS, err := stdio.NewClient(c2sR, s2cW).OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	if err != nil {
		t.Fatalf("OpenByteStream srvBS: %v", err)
	}
	cliBS, err := stdio.NewClient(s2cR, c2sW).OpenByteStream(t.Context(), transport.Target{}, transport.StreamHead{Scheme: "stdio"})
	if err != nil {
		t.Fatalf("OpenByteStream cliBS: %v", err)
	}
	srvPS := transport.Frame(srvBS, ndjson.Framer{}, 1<<20, 1<<20)
	cliPS := transport.Frame(cliBS, ndjson.Framer{}, 1<<20, 1<<20)

	stdioSrvProto := mcp.NewStdioProtocol(mcp.WithServerInfo("hs-srv", "1.0"))
	hsErrCh := make(chan error, 1)
	go func() {
		_, hErr := stdioSrvProto.Handshaker().ServerHandshake(t.Context(), srvPS)
		hsErrCh <- hErr
	}()

	// Pre-initialize ping #1 before initialize.
	if err := cliPS.WritePacket(t.Context(), &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":101,"method":"ping"}`)}); err != nil {
		t.Fatalf("WritePacket pre-init ping: %v", err)
	}
	pong1, err := cliPS.ReadPacket(t.Context())
	if err != nil || string(pong1.Payload) != `{"jsonrpc":"2.0","id":101,"result":{}}` {
		t.Fatalf("unexpected pre-init pong1: pkt=%+v err=%v", pong1, err)
	}

	// Send initialize.
	if err := cliPS.WritePacket(t.Context(), &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":"i-1","method":"initialize","params":{}}`)}); err != nil {
		t.Fatalf("WritePacket initialize: %v", err)
	}
	if _, err := cliPS.ReadPacket(t.Context()); err != nil {
		t.Fatalf("ReadPacket initialize response: %v", err)
	}

	// Pre-initialized ping #2 before notifications/initialized.
	if err := cliPS.WritePacket(t.Context(), &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":102,"method":"ping"}`)}); err != nil {
		t.Fatalf("WritePacket mid-handshake ping: %v", err)
	}
	pong2, err := cliPS.ReadPacket(t.Context())
	if err != nil || string(pong2.Payload) != `{"jsonrpc":"2.0","id":102,"result":{}}` {
		t.Fatalf("unexpected mid-handshake pong2: pkt=%+v err=%v", pong2, err)
	}

	// Complete handshake with notifications/initialized.
	if err := cliPS.WritePacket(t.Context(), &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)}); err != nil {
		t.Fatalf("WritePacket notifications/initialized: %v", err)
	}
	if err := <-hsErrCh; err != nil {
		t.Fatalf("ServerHandshake failed: %v", err)
	}
}

func TestMCPStreamableHTTPGETSSEServerPushAndDeleteTermination(t *testing.T) {
	t.Parallel()

	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer httpSrv.Close(context.Background())

	proto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("push-mcp", "1.0.0"))
	srv := server.New(server.WithTransports(httpSrv), server.WithProtocols(proto))
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "math.v1.Calc", Name: "Add", Pattern: contract.PatternUnary,
	}, func(_ context.Context, r *addReq) (*addResp, error) {
		return &addResp{Sum: r.A + r.B}, nil
	})
	proto.BindServer(srv)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	// _mcp/notifications/stream must NEVER appear in ProjectTools().
	for _, td := range proto.ProjectTools() {
		if strings.Contains(td.Name, "notifications") || strings.Contains(td.Name, "_mcp") {
			t.Fatalf("internal SSE operation leaked into ProjectTools: %+v", td)
		}
	}

	url := "http://" + httpSrv.Addr() + "/mcp"

	// Initialize two distinct sessions.
	initResp1, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`, nil)
	sid1 := initResp1.Header.Get("Mcp-Session-Id")
	if initResp1.StatusCode != http.StatusOK || sid1 == "" {
		t.Fatalf("init 1 failed: status=%d sid=%q", initResp1.StatusCode, sid1)
	}
	initResp2, _ := doMCPReq(t, http.MethodPost, url, `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{}}`, nil)
	sid2 := initResp2.Header.Get("Mcp-Session-Id")
	if initResp2.StatusCode != http.StatusOK || sid2 == "" {
		t.Fatalf("init 2 failed: status=%d sid=%q", initResp2.StatusCode, sid2)
	}

	// Notification pushed right before GET /mcp connects is buffered and not dropped.
	if err := proto.NotifySession(ctx, sid1, "notifications/message", map[string]any{"seq": 0, "stage": "pre-connect"}); err != nil {
		t.Fatalf("pre-connect NotifySession failed: %v", err)
	}

	// Unknown session NotifySession returns CodeNotFound.
	if err := proto.NotifySession(ctx, "nonexistent", "notifications/message", nil); errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("NotifySession(nonexistent) = %v, want CodeNotFound", err)
	}

	openSSE := func(sid, accept string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("NewRequest GET: %v", err)
		}
		req.Header.Set("Mcp-Session-Id", sid)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /mcp failed: %v", err)
		}
		return resp
	}

	// Open two concurrent GET /mcp SSE streams on sid1 (after pre-connect notification; first drains backlog,
	// then both receive subsequent live notifications) and one on sid2.
	sse1A := openSSE(sid1, "text/event-stream")
	defer sse1A.Body.Close()
	if sse1A.StatusCode != http.StatusOK ||
		!strings.HasPrefix(sse1A.Header.Get("Content-Type"), "text/event-stream") ||
		sse1A.Header.Get("Cache-Control") != "no-cache" ||
		sse1A.Header.Get("Mcp-Session-Id") != sid1 {
		t.Fatalf("unexpected GET /mcp headers: status=%d hdr=%+v", sse1A.StatusCode, sse1A.Header)
	}

	readSSE := func(r io.Reader) (string, map[string]any) {
		t.Helper()
		pkt, err := sse.Framer{}.ReadPacket(r, 1<<20)
		if err != nil {
			t.Fatalf("sse ReadPacket failed: %v", err)
		}
		var payload map[string]any
		if err := json.Unmarshal(pkt.Payload, &payload); err != nil {
			t.Fatalf("invalid JSON-RPC SSE payload %q: %v", pkt.Payload, err)
		}
		return pkt.Attrs["sse.event"], payload
	}

	// Drain pre-connect buffered notification from sse1A.
	ev0, msg0 := readSSE(sse1A.Body)
	if ev0 != "message" || msg0["jsonrpc"] != "2.0" || msg0["method"] != "notifications/message" ||
		msg0["params"].(map[string]any)["stage"] != "pre-connect" {
		t.Fatalf("unexpected pre-connect event: ev=%q msg=%+v", ev0, msg0)
	}

	// Attach a second concurrent listener on sid1 (Accept: */*) and one on sid2 (omitted Accept).
	sse1B := openSSE(sid1, "*/*")
	defer sse1B.Body.Close()
	sse2 := openSSE(sid2, "")
	defer sse2.Body.Close()

	// NotifySession(sid1) reaches both sse1A and sse1B, and NOT sse2.
	if err := proto.NotifySession(ctx, sid1, "notifications/progress", map[string]any{"pct": 50}); err != nil {
		t.Fatalf("NotifySession(sid1) failed: %v", err)
	}
	for idx, r := range []io.Reader{sse1A.Body, sse1B.Body} {
		ev, msg := readSSE(r)
		if ev != "message" || msg["method"] != "notifications/progress" || msg["params"].(map[string]any)["pct"] != float64(50) {
			t.Fatalf("listener %d unexpected event: ev=%q msg=%+v", idx, ev, msg)
		}
	}

	// BroadcastNotification reaches sid1 (both listeners) and sid2.
	if err := proto.BroadcastNotification(ctx, "notifications/tools/list_changed", map[string]any{"reason": "reload"}); err != nil {
		t.Fatalf("BroadcastNotification failed: %v", err)
	}
	for idx, r := range []io.Reader{sse1A.Body, sse1B.Body, sse2.Body} {
		ev, msg := readSSE(r)
		if ev != "message" || msg["method"] != "notifications/tools/list_changed" {
			t.Fatalf("broadcast listener %d unexpected event: ev=%q msg=%+v", idx, ev, msg)
		}
	}

	// DELETE /mcp for sid1 returns 204 No Content and cleanly closes BOTH sse1A and sse1B!
	delResp, _ := doMCPReq(t, http.MethodDelete, url, "", map[string]string{"Mcp-Session-Id": sid1})
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /mcp sid1: status=%d, want 204", delResp.StatusCode)
	}
	for idx, r := range []io.Reader{sse1A.Body, sse1B.Body} {
		if pkt, err := (sse.Framer{}).ReadPacket(r, 1<<20); err != io.EOF {
			t.Fatalf("expected io.EOF on sid1 SSE listener %d after DELETE, got pkt=%+v err=%v", idx, pkt, err)
		}
	}

	// sid2 remains active and still receives targeted notifications (including via Argos Client.OpenStream)!
	httpCli := httptransport.NewClientTransport()
	defer httpCli.Close(context.Background())
	openedBS := make(chan transport.ByteStream, 1)
	argosMCPCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(&headWaitClientTransport{ClientTransport: httpCli, opened: openedBS}),
		client.WithProtocol(mcp.NewStreamableHTTPProtocol()),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	cliStream, err := argosMCPCli.OpenStream(ctx, mcp.InternalService, "notifications/stream", message.Metadata{
		mcp.HeaderMCPSessionID: {sid2},
	})
	if err != nil {
		t.Fatalf("Argos Client OpenStream GET /mcp failed: %v", err)
	}
	defer client.CloseStream(cliStream)
	respHead := (<-openedBS).Head()
	if respHead.Attrs["http.status"] != "200" || respHead.Headers.Get(mcp.HeaderMCPSessionID) != sid2 {
		t.Fatalf("Argos Client GET /mcp unexpected response head: %+v", respHead)
	}
	if gotSid := cliStream.Meta().Get(mcp.HeaderMCPSessionID); gotSid != sid2 {
		t.Fatalf("Argos Client GET /mcp response Mcp-Session-Id = %q, want %q", gotSid, sid2)
	}

	if err := proto.NotifySession(ctx, sid2, "notifications/ping_event", map[string]any{"alive": true}); err != nil {
		t.Fatalf("NotifySession(sid2) after sid1 delete failed: %v", err)
	}
	ev2, msg2 := readSSE(sse2.Body)
	if ev2 != "message" || msg2["method"] != "notifications/ping_event" {
		t.Fatalf("sid2 unexpected event: ev=%q msg=%+v", ev2, msg2)
	}
	cliEnv, err := cliStream.Recv()
	if err != nil || cliEnv.Service != "notifications" || cliEnv.Method != "ping_event" || cliEnv.Body.(map[string]any)["alive"] != true {
		t.Fatalf("Argos Client SSE Recv mismatch: env=%+v err=%v", cliEnv, err)
	}

	delResp2, _ := doMCPReq(t, http.MethodDelete, url, "", map[string]string{"Mcp-Session-Id": sid2})
	if delResp2.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /mcp sid2: status=%d, want 204", delResp2.StatusCode)
	}
	if _, err := cliStream.Recv(); err != io.EOF {
		t.Fatalf("expected io.EOF on Argos Client SSE stream after DELETE, got %v", err)
	}
}

func TestMCPSSENotifyBackpressureAndIdleTTLSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		proto := mcp.NewStreamableHTTPProtocol(mcp.WithSessionIdleTTL(5 * time.Second))
		reqCh := make(chan transport.PacketStream, 8)
		tr := &chanPacketTransport{ch: reqCh}
		srv := server.New(server.WithTransports(tr), server.WithProtocols(proto))
		proto.BindServer(srv)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve(ctx)
		}()

		// Create session via initialize.
		initSt := &inMemStream{
			head: transport.StreamHead{Method: http.MethodPost, Path: "/mcp", Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "content-type": {"application/json"}}},
			req:  &transport.Packet{Payload: []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)},
			resp: make(chan *transport.Packet, 1),
		}
		reqCh <- initSt
		initPkt := <-initSt.resp
		sid := initPkt.Headers.Get("mcp-session-id")
		if sid == "" {
			t.Fatalf("missing session id: %+v", initPkt)
		}

		// Fill backlog to capacity (64) before any SSE stream connects; 65th must return CodeResourceExhausted.
		for i := range 64 {
			if err := proto.NotifySession(ctx, sid, "notifications/item", map[string]any{"i": i}); err != nil {
				t.Fatalf("NotifySession[%d] failed: %v", i, err)
			}
		}
		if err := proto.NotifySession(ctx, sid, "notifications/overflow", nil); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected CodeResourceExhausted on full buffer, got %v", err)
		}

		// Open GET /mcp stream; drains 64 items. Server-side NotifySession at +3s must NOT refresh idle TTL.
		sseSt := &sseCaptureStream{
			head: transport.StreamHead{
				Method:  http.MethodGet,
				Path:    "/mcp",
				Headers: message.Metadata{"host": {"127.0.0.1:8080"}, "accept": {"text/event-stream"}, "mcp-session-id": {sid}},
			},
			events: make(chan *transport.Packet, 128),
			closed: make(chan struct{}),
		}
		reqCh <- sseSt
		for range 64 {
			<-sseSt.events
		}

		time.Sleep(3 * time.Second)
		if err := proto.NotifySession(ctx, sid, "notifications/keepalive", map[string]any{"t": 3}); err != nil {
			t.Fatalf("NotifySession at +3s failed: %v", err)
		}
		<-sseSt.events

		// At +1s more (4s total, < 5s idle TTL), stream must still be open.
		time.Sleep(1 * time.Second)
		synctest.Wait()
		select {
		case <-sseSt.closed:
			t.Fatal("GET /mcp closed prematurely before idle TTL expired")
		default:
		}

		// Advance past 5s idle TTL (+2s more = 6s total; NotifySession did NOT extend TTL) -> stream closes cleanly!
		time.Sleep(2 * time.Second)
		<-sseSt.closed

		cancel()
		close(reqCh)
		<-done
	})
}

type chanPacketTransport struct {
	ch chan transport.PacketStream
}

func (c *chanPacketTransport) Addr() string                { return "127.0.0.1:0" }
func (c *chanPacketTransport) Close(context.Context) error { return nil }
func (c *chanPacketTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "packet only")
}
func (c *chanPacketTransport) ServePackets(ctx context.Context, onStream func(context.Context, transport.PacketStream)) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case ps, ok := <-c.ch:
			if !ok {
				return nil
			}
			go onStream(ctx, ps)
		}
	}
}

type sseCaptureStream struct {
	head      transport.StreamHead
	events    chan *transport.Packet
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *sseCaptureStream) Context() context.Context                              { return context.Background() }
func (s *sseCaptureStream) Head() transport.StreamHead                            { return s.head }
func (s *sseCaptureStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *sseCaptureStream) ReadPacket(context.Context) (*transport.Packet, error) { return nil, io.EOF }
func (s *sseCaptureStream) WritePacket(_ context.Context, pkt *transport.Packet) error {
	if pkt != nil && pkt.Attrs["mcp.sse_open"] == "true" {
		return nil
	}
	s.events <- pkt
	return nil
}
func (s *sseCaptureStream) Trailers() message.Metadata           { return nil }
func (s *sseCaptureStream) WriteTrailers(message.Metadata) error { return nil }
func (s *sseCaptureStream) CloseWrite() error                    { return nil }
func (s *sseCaptureStream) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

type headWaitClientTransport struct {
	transport.ClientTransport
	opened chan transport.ByteStream
}

func (t *headWaitClientTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	bs, err := t.ClientTransport.OpenByteStream(ctx, target, head)
	if err == nil {
		select {
		case t.opened <- bs:
		default:
		}
	}
	return bs, err
}
