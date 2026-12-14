package mcp_test

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/codec/httpjson"
	"github.com/argos-io/argos/plugin/std/codec/mcp"
	"github.com/argos-io/argos/plugin/std/framer/ndjson"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	"github.com/argos-io/argos/plugin/std/transport/stdio"
)

type addReq struct {
	A int `json:"a"`
	B int `json:"b"`
}
type addResp struct {
	Sum int `json:"sum"`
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

	// Perform Client -> Server tools/call.
	res1, err := cliPeer.Invoke(ctx, &message.Envelope{
		Service: "calc",
		Method:  "Add",
		Pattern: message.PatternUnary,
		Body:    &addReq{A: 5, B: 6},
	}, calcSpec)
	if err != nil || res1.Body.(*addResp).Sum != 11 {
		t.Fatalf("Stdio Client->Server tools/call failed: err=%v res=%+v", err, res1)
	}

	// Server -> Client reverse call sampling/createMessage on the SAME stdio connection!
	res2, err := srvPeer.Invoke(ctx, &message.Envelope{
		Service: "sampling",
		Method:  "createMessage",
		Pattern: message.PatternUnary,
		Meta:    message.Metadata{mcp.HeaderMCPKind: []string{"raw_rpc"}},
		Body:    map[string]any{"messages": []string{"hello"}},
	}, samplingSpec)
	if err != nil {
		t.Fatalf("Stdio Server->Client sampling/createMessage failed: %v", err)
	}
	if res2.Body.(map[string]any)["content"] != "sampled-ok" {
		t.Fatalf("unexpected reverse sampling result: %+v", res2.Body)
	}

	cancel()
	_ = c2sW.Close()
	_ = c2sR.Close()
	_ = s2cW.Close()
	_ = s2cR.Close()
	wg.Wait()
}
