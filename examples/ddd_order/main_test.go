package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/argos-io/argos/core/client"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/examples/ddd_order/internal/interfaces/rpc"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	"github.com/argos-io/argos/plugin/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

func TestDDDOrderEndToEndAcrossProtocolsAndErrorMapping(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	rt, err := startDDDApp(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("startDDDApp failed: %v", err)
	}
	defer rt.Close(context.Background())

	// 1. HTTP/REST POST /v1/orders creates aggregate & publishes CloudEvents OrderCreated
	restRes, err := http.Post("http://"+rt.Addr()+"/v1/orders", "application/json",
		bytes.NewBufferString(`{"customer_id":"cust-9","item":"monitor"}`))
	if err != nil {
		t.Fatalf("HTTP POST /v1/orders failed: %v", err)
	}
	defer restRes.Body.Close()
	if restRes.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", restRes.StatusCode)
	}
	var created rpc.OrderViewDTO
	if err := json.NewDecoder(restRes.Body).Decode(&created); err != nil {
		t.Fatalf("decode REST response: %v", err)
	}
	if created.OrderID == "" || created.Status != "created" || created.Item != "monitor" {
		t.Fatalf("unexpected REST created order: %+v", created)
	}

	if gotEv := <-rt.createdEvents; gotEv != created.OrderID {
		t.Fatalf("expected CloudEvents created order %q, got %q", created.OrderID, gotEv)
	}
	if rt.broker.AckedCount() < 1 {
		t.Fatalf("expected at least 1 acked CloudEvent, got %d", rt.broker.AckedCount())
	}

	// 2. HTTP/REST GET /v1/orders/{order_id} binds path ParamBinder cleanly
	getRes, err := http.Get("http://" + rt.Addr() + "/v1/orders/" + created.OrderID)
	if err != nil {
		t.Fatalf("HTTP GET failed: %v", err)
	}
	defer getRes.Body.Close()
	if getRes.StatusCode != http.StatusOK {
		t.Fatalf("GET expected 200 OK, got %d", getRes.StatusCode)
	}
	var gotREST rpc.OrderViewDTO
	_ = json.NewDecoder(getRes.Body).Decode(&gotREST)
	if gotREST.OrderID != created.OrderID || gotREST.CustomerID != "cust-9" {
		t.Fatalf("unexpected GET order payload: %+v", gotREST)
	}

	// 3. Connect RPC GetOrder + Native gRPC (h2c) GetOrder read the SAME aggregate
	httpStdCli := httptransport.NewClientTransport()
	defer httpStdCli.Close(context.Background())
	httpH2CCli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer httpH2CCli.Close(context.Background())

	connCli := client.New(
		client.WithTarget(rt.Addr()),
		client.WithTransport(httpStdCli),
		client.WithProtocol(connectcodec.NewProtocol()),
		client.WithContracts(rt.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	gotConn, err := client.Call[rpc.GetOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "GetOrder", &rpc.GetOrderDTO{
		OrderID: created.OrderID,
	})
	if err != nil || gotConn.Item != "monitor" {
		t.Fatalf("Connect GetOrder failed: resp=%+v err=%v", gotConn, err)
	}

	grpcCli := client.New(
		client.WithTarget(rt.Addr()),
		client.WithTransport(httpH2CCli),
		client.WithProtocol(grpccodec.NewProtocol()),
		client.WithContracts(rt.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	gotGRPC, err := client.Call[rpc.GetOrderDTO, rpc.OrderViewDTO](ctx, grpcCli, "ddd.order.v1.OrderService", "GetOrder", &rpc.GetOrderDTO{
		OrderID: created.OrderID,
	})
	if err != nil || gotGRPC.Item != "monitor" {
		t.Fatalf("gRPC GetOrder failed: resp=%+v err=%v", gotGRPC, err)
	}

	// 4. MCP Streamable HTTP tools/list + tools/call on the SAME port (/mcp)
	mcpCli := client.New(
		client.WithTarget(rt.Addr()),
		client.WithTransport(httpStdCli),
		client.WithProtocol(mcp.NewStreamableHTTPProtocol()),
		client.WithContracts(rt.contracts),
		client.WithSelector(&naming.Selector{}),
	)
	listEnv, err := mcpCli.InvokeDynamic(ctx, mcp.InternalService, "tools/list", map[string]any{})
	if err != nil {
		t.Fatalf("MCP tools/list failed: %v", err)
	}
	tools := listEnv.Body.(map[string]any)["tools"].([]any)
	if len(tools) != 3 {
		t.Fatalf("expected 3 MCP tools (CreateOrder, GetOrder, CancelOrder), got %d", len(tools))
	}
	gotMCP, err := client.Call[rpc.GetOrderDTO, rpc.OrderViewDTO](ctx, mcpCli, "ddd.order.v1.OrderService", "GetOrder", &rpc.GetOrderDTO{
		OrderID: created.OrderID,
	})
	if err != nil || gotMCP.OrderID != created.OrderID {
		t.Fatalf("MCP GetOrder failed: resp=%+v err=%v", gotMCP, err)
	}

	// 5. errmap translates pure domain ErrOrderNotFound -> CodeNotFound (HTTP 404 & Connect not_found)
	_, err = client.Call[rpc.GetOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "GetOrder", &rpc.GetOrderDTO{
		OrderID: "ord-does-not-exist",
	})
	if argoserr.CodeOf(err) != argoserr.CodeNotFound {
		t.Fatalf("expected CodeNotFound via errmap, got %v", err)
	}

	missREST, err := http.Get("http://" + rt.Addr() + "/v1/orders/ord-does-not-exist")
	if err != nil {
		t.Fatal(err)
	}
	_ = missREST.Body.Close()
	if missREST.StatusCode != http.StatusNotFound {
		t.Fatalf("expected HTTP 404 via errmap, got %d", missREST.StatusCode)
	}

	// 6. Double CancelOrder translates domain ErrOrderAlreadyCanceled -> CodeFailedPrecondition
	canceled, err := client.Call[rpc.CancelOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "CancelOrder", &rpc.CancelOrderDTO{
		OrderID: created.OrderID,
	})
	if err != nil || canceled.Status != "canceled" {
		t.Fatalf("first CancelOrder failed: resp=%+v err=%v", canceled, err)
	}
	if gotEv := <-rt.canceledEvts; gotEv != created.OrderID {
		t.Fatalf("expected canceled CloudEvent for %q, got %q", created.OrderID, gotEv)
	}

	_, err = client.Call[rpc.CancelOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "CancelOrder", &rpc.CancelOrderDTO{
		OrderID: created.OrderID,
	})
	if argoserr.CodeOf(err) != argoserr.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on double cancel, got %v", err)
	}
}
