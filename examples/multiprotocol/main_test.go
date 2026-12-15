package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/naming"
	connectcodec "github.com/argos-io/argos/plugin/std/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/std/codec/grpc"
	"github.com/argos-io/argos/plugin/std/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
)

func TestMultiprotocolExampleSinglePortAllProtocolsAndAdmin(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ex, err := startExample(ctx, []string{
		"--listen=127.0.0.1:0",
		"--admin-listen=127.0.0.1:0",
	}, nil, io.Discard)
	if err != nil {
		t.Fatalf("startExample failed: %v", err)
	}
	defer ex.Close(context.Background())

	httpStdCli := httptransport.NewClientTransport()
	defer httpStdCli.Close(context.Background())

	httpH2CCli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer httpH2CCli.Close(context.Background())

	// 1. Native Connect RPC against single business port
	connCli := client.New(
		client.WithTarget(ex.BizAddr()),
		client.WithTransport(httpStdCli),
		client.WithProtocol(connectcodec.NewProtocol()),
		client.WithContracts(ex.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	connResp, err := client.Call[CreateOrderRequest, CreateOrderResponse](ctx, connCli, "acme.order.v1.OrderService", "CreateOrder", &CreateOrderRequest{
		OrgID: "acme",
		Item:  "connect-book",
	})
	if err != nil || connResp.OrderID != "ord-acme-001" || connResp.Protocol != "connect" {
		t.Fatalf("Connect call failed: resp=%+v err=%v", connResp, err)
	}

	// 2. Native gRPC (h2c) against the SAME port
	grpcCli := client.New(
		client.WithTarget(ex.BizAddr()),
		client.WithTransport(httpH2CCli),
		client.WithProtocol(grpccodec.NewProtocol()),
		client.WithContracts(ex.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	grpcResp, err := client.Call[CreateOrderRequest, CreateOrderResponse](ctx, grpcCli, "acme.order.v1.OrderService", "CreateOrder", &CreateOrderRequest{
		OrgID: "acme",
		Item:  "grpc-gpu",
	})
	if err != nil || grpcResp.OrderID != "ord-acme-001" || grpcResp.Protocol != "grpc" {
		t.Fatalf("gRPC call failed: resp=%+v err=%v", grpcResp, err)
	}

	// 3. HTTP/REST with path ParamBinder + Filter header on the SAME port
	restRes, err := http.Post("http://"+ex.BizAddr()+"/v1/orgs/acme/orders", "application/json", bytes.NewBufferString(`{"item":"rest-ssd"}`))
	if err != nil {
		t.Fatalf("REST POST failed: %v", err)
	}
	defer restRes.Body.Close()
	if restRes.StatusCode != http.StatusOK {
		t.Fatalf("REST expected 200 OK, got %d", restRes.StatusCode)
	}
	if restRes.Header.Get("X-Argos-Example") != "multiprotocol" {
		t.Fatalf("expected audit Filter header x-argos-example=multiprotocol, got %v", restRes.Header)
	}
	var restBody CreateOrderResponse
	if err := json.NewDecoder(restRes.Body).Decode(&restBody); err != nil {
		t.Fatalf("decode REST body: %v", err)
	}
	if restBody.OrgID != "acme" || restBody.Item != "rest-ssd" || restBody.Protocol != "httpjson" {
		t.Fatalf("unexpected REST body: %+v", restBody)
	}

	// 4. MCP Streamable HTTP tools/list + tools/call on the SAME port (/mcp)
	mcpCli := client.New(
		client.WithTarget(ex.BizAddr()),
		client.WithTransport(httpStdCli),
		client.WithProtocol(mcp.NewStreamableHTTPProtocol()),
		client.WithContracts(ex.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	listEnv, err := mcpCli.InvokeDynamic(ctx, mcp.InternalService, "tools/list", map[string]any{})
	if err != nil {
		t.Fatalf("MCP tools/list failed: %v", err)
	}
	tools := listEnv.Body.(map[string]any)["tools"].([]any)
	if len(tools) != 1 || tools[0].(map[string]any)["name"] != "acme.order.v1.OrderService.CreateOrder" {
		t.Fatalf("unexpected MCP tools/list output: %+v", tools)
	}
	mcpResp, err := client.Call[CreateOrderRequest, CreateOrderResponse](ctx, mcpCli, "acme.order.v1.OrderService", "CreateOrder", &CreateOrderRequest{
		OrgID: "acme",
		Item:  "mcp-agent-tool",
	})
	if err != nil || mcpResp.Item != "mcp-agent-tool" {
		t.Fatalf("MCP tools/call failed: resp=%+v err=%v", mcpResp, err)
	}

	// 5. Admin /healthz, /readyz, /introspect/manifest, /introspect/config
	for _, endpoint := range []string{"/healthz", "/readyz", "/introspect/manifest", "/introspect/config"} {
		resp, err := http.Get("http://" + ex.AdminAddr() + endpoint)
		if err != nil {
			t.Fatalf("GET %s failed: %v", endpoint, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s expected 200 OK, got %d", endpoint, resp.StatusCode)
		}
	}
}
