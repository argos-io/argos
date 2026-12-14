package std_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/codec/binary"
	"github.com/argos-io/argos/plugin/std/codec/cloudevents"
	gzipcodec "github.com/argos-io/argos/plugin/std/codec/gzip"
	"github.com/argos-io/argos/plugin/std/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/std/codec/json"
	"github.com/argos-io/argos/plugin/std/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	tcptransport "github.com/argos-io/argos/plugin/std/transport/tcp"
	"github.com/argos-io/argos/testing/argostest"
)

type orderReq struct {
	OrgID string `json:"org_id"`
	Item  string `json:"item"`
}

func (r *orderReq) BindParam(source contract.ParamSource, name string, values []string) error {
	if source == contract.ParamPath && name == "org_id" && len(values) > 0 {
		r.OrgID = values[0]
	}
	return nil
}

type orderResp struct {
	OrderID string `json:"order_id"`
	OrgID   string `json:"org_id"`
	Item    string `json:"item"`
}

func TestOneServiceMultiProtocolCoexistenceZeroConfig(t *testing.T) {
	t.Parallel()

	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcpSrv, err := tcptransport.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	broker := argostest.NewMemBusBroker()

	mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("orders-mcp", "1.0.0"))
	restProto := httpjson.NewProtocol()
	binProto := binary.NewProtocol()
	ceProto := cloudevents.NewProtocol("urn:argos:orders", nil)

	srv := server.New(
		server.WithTransports(httpSrv, tcpSrv, broker),
		server.WithProtocols(mcpProto, restProto, binProto, ceProto),
	)

	// ONE business service implementation registered once!
	createOp := &contract.Operation{
		Service:     "acme.order.v1.OrderService",
		Name:        "CreateOrder",
		Description: "Create an order",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectMutating,
		Idempotent:  true,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orgs/{org_id}/orders"},
		InputSchema: json.RawMessage(`{"type":"object","properties":{"org_id":{"type":"string"},"item":{"type":"string"}}}`),
	}
	_ = server.RegisterTypedUnary(srv, createOp, func(_ context.Context, r *orderReq) (*orderResp, error) {
		return &orderResp{
			OrderID: "ord-multi-1",
			OrgID:   r.OrgID,
			Item:    r.Item,
		}, nil
	})

	watchOp := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "WatchOrders",
		Pattern: contract.PatternServerStream,
		HTTP:    &contract.HTTPBinding{Method: "POST", Path: "/v1/orders/watch"},
	}
	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation:   watchOp,
		NewRequest:  func() any { return new(orderReq) },
		NewResponse: func() any { return new(orderResp) },
	}, func(_ context.Context, s pipeline.Stream) error {
		req, err := s.Recv()
		if err != nil {
			return err
		}
		r := req.Body.(*orderReq)
		return s.Send(&message.Envelope{
			Meta: message.Metadata{"sse.event": []string{"created"}},
			Body: &orderResp{OrderID: "ord-sse-1", OrgID: r.OrgID, Item: r.Item},
		})
	})

	eventDone := make(chan string, 1)
	eventOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "OrderAudited",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(orderReq) },
	}
	_ = srv.RegisterUnary(eventOp, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		_ = req.Delivery.Ack(ctx)
		eventDone <- req.Body.(*orderReq).Item
		return nil, nil
	})

	mcpProto.BindServer(srv)

	// Zero-config App lifecycle
	application := app.New(
		app.WithName("multi-proto-orders"),
		app.WithServers(srv),
	)
	if err := application.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	defer application.Shutdown(context.Background())

	if err := broker.WaitSubscriber(t.Context(), "*"); err != nil {
		t.Fatalf("WaitSubscriber failed: %v", err)
	}

	httpCli := httptransport.NewClientTransport()
	defer httpCli.Close(context.Background())
	tcpCli := tcptransport.NewClientTransport("tcp")
	defer tcpCli.Close(context.Background())

	// 1. HTTP/REST Client hits single HTTP port
	restCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(restProto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	r1, err := client.Call[orderReq, orderResp](t.Context(), restCli, createOp.Service, createOp.Name, &orderReq{OrgID: "org1", Item: "book"})
	if err != nil || r1.OrgID != "org1" || r1.Item != "book" {
		t.Fatalf("REST call failed: err=%v resp=%+v", err, r1)
	}

	// 2. SSE Client hits SAME HTTP port
	sseCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(httpjson.NewProtocol(httpjson.WithClientSSE())),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	st, err := sseCli.OpenStream(t.Context(), watchOp.Service, watchOp.Name, nil)
	if err != nil {
		t.Fatalf("SSE OpenStream failed: %v", err)
	}
	_ = st.Send(&message.Envelope{Service: watchOp.Service, Method: watchOp.Name, Body: &orderReq{OrgID: "org2", Item: "pen"}})
	_ = st.CloseSend()
	ev, err := st.Recv()
	if err != nil || ev.Body.(*orderResp).Item != "pen" {
		t.Fatalf("SSE Recv failed: err=%v ev=%+v", err, ev)
	}
	if _, err := st.Recv(); err != io.EOF {
		t.Fatalf("expected io.EOF after SSE event, got %v", err)
	}

	// 3. MCP Streamable HTTP Agent Client hits SAME HTTP port (/mcp)
	mcpCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(mcpProto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	r3, err := client.Call[orderReq, orderResp](t.Context(), mcpCli, createOp.Service, createOp.Name, &orderReq{OrgID: "org3", Item: "gpu"})
	if err != nil || r3.Item != "gpu" {
		t.Fatalf("MCP HTTP call failed: err=%v resp=%+v", err, r3)
	}

	// 4. Custom Binary TCP Client hits Binary TCP port
	binCli := client.New(
		client.WithTarget(tcpSrv.Addr()),
		client.WithTransport(tcpCli),
		client.WithProtocol(binProto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	r4, err := client.Call[orderReq, orderResp](t.Context(), binCli, createOp.Service, createOp.Name, &orderReq{OrgID: "org4", Item: "ssd"})
	if err != nil || r4.Item != "ssd" {
		t.Fatalf("Binary TCP call failed: err=%v resp=%+v", err, r4)
	}

	// 5. CloudEvents OneWay over MemBusBroker
	pub, _ := broker.OpenPacketStream(t.Context(), transport.Target{Address: "orders.audit"}, transport.StreamHead{Path: "orders.audit"})
	cePkt, _ := ceProto.Codec().EncodeRequest(t.Context(), &message.Envelope{
		Service: eventOp.Operation.Service,
		Method:  eventOp.Operation.Name,
		Pattern: message.PatternOneWay,
		Body:    &orderReq{OrgID: "org5", Item: "audited-item"},
	}, eventOp, ceProto.CodecRegistry())
	_ = pub.WritePacket(t.Context(), cePkt)
	if got := <-eventDone; got != "audited-item" {
		t.Fatalf("CloudEvents OneWay mismatch: got %q", got)
	}
}

func TestOrthogonalSerializerAndTransportMatrix(t *testing.T) {
	t.Parallel()

	// Business handler completely unaware of transport/serializer/compressor!
	bizHandler := func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		var payload []byte
		switch b := req.Body.(type) {
		case []byte:
			payload = b
		case map[string]any:
			payload = []byte(fmt.Sprint(b["msg"]))
		default:
			payload = req.Raw
		}
		return &message.Envelope{
			Service: req.Service,
			Method:  req.Method,
			Body:    append([]byte("echo:"), payload...),
		}, nil
	}

	spec := &contract.OperationSpec{
		Operation: &contract.Operation{Service: "ortho.Svc", Name: "Echo", Pattern: contract.PatternUnary},
	}

	type combo struct {
		name string
		ser  codec.Serializer
		comp codec.Compressor
		uds  bool
	}
	combos := []combo{
		{name: "Raw+Identity+MemPipe", ser: codec.RawSerializer{}, comp: codec.IdentityCompressor{}},
		{name: "Raw+Gzip+UDS", ser: codec.RawSerializer{}, comp: gzipcodec.Compressor{}, uds: true},
		{name: "JSON+Gzip+MemPipe", ser: jsoncodec.Serializer{}, comp: gzipcodec.Compressor{}},
	}

	for _, c := range combos {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			reg := codec.NewRegistry()
			reg.DefaultSerializer = c.ser
			reg.RegisterSerializer(c.ser)
			reg.DefaultCompressor = c.comp
			reg.RegisterCompressor(c.comp)
			proto := binary.NewProtocol(binary.WithRegistry(reg))

			var (
				srvTr transport.ServerTransport
				cliTr transport.ClientTransport
				addr  string
			)
			if c.uds {
				s, err := tcptransport.Listen("unix", filepath.Join(t.TempDir(), "ortho.sock"))
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close(context.Background())
				uc := tcptransport.NewClientTransport("unix")
				defer uc.Close(context.Background())
				srvTr, cliTr, addr = s, uc, s.Addr()
			} else {
				mp := argostest.NewMemPipeTransport()
				defer mp.Close(context.Background())
				srvTr, cliTr, addr = mp, mp, mp.Addr()
			}

			srv := server.New(server.WithTransports(srvTr), server.WithProtocols(proto))
			_ = srv.RegisterUnary(spec, bizHandler)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() { _ = srv.Serve(ctx) }()

			cli := client.New(
				client.WithTarget(addr),
				client.WithTransport(cliTr),
				client.WithProtocol(proto),
				client.WithSelector(&naming.Selector{}),
			)

			var reqBody any = []byte("ping")
			if c.ser.Name() == "json" {
				reqBody = map[string]any{"msg": "ping"}
			}
			resp, err := cli.InvokeDynamic(ctx, "ortho.Svc", "Echo", reqBody)
			if err != nil {
				t.Fatalf("InvokeDynamic failed: %v", err)
			}
			if c.ser.Name() == "raw" {
				if string(resp.Body.([]byte)) != "echo:ping" {
					t.Fatalf("unexpected raw response: %q", resp.Body)
				}
			}
		})
	}
}
