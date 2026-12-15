// Command ddd_order serves as a golden DDD + Hexagonal reference built on Argos:
// zero-dependency internal/domain -> CQRS internal/application -> errmap + multi-protocol
// internal/interfaces (Connect, native gRPC, HTTP/REST, MCP, CloudEvents) -> internal/infrastructure.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/server"
	apporder "github.com/argos-io/argos/examples/ddd_order/internal/application/order"
	"github.com/argos-io/argos/examples/ddd_order/internal/infrastructure/persistence"
	"github.com/argos-io/argos/examples/ddd_order/internal/infrastructure/publisher"
	"github.com/argos-io/argos/examples/ddd_order/internal/interfaces/rpc"
	"github.com/argos-io/argos/examples/ddd_order/internal/interfaces/subscriber"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	"github.com/argos-io/argos/plugin/codec/mcp"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
	"github.com/argos-io/argos/testing/argostest"
)

type dddRuntime struct {
	app           *app.App
	httpTr        *httptransport.ServerTransport
	broker        *argostest.MemBusBroker
	contracts     *contract.Registry
	createdEvents chan string
	canceledEvts  chan string
}

func (r *dddRuntime) Addr() string {
	return r.httpTr.Addr()
}

func (r *dddRuntime) Close(ctx context.Context) error {
	_ = r.broker.Close(ctx)
	return r.app.Shutdown(ctx)
}

func startDDDApp(ctx context.Context, listenAddr string) (*dddRuntime, error) {
	httpTr, err := httptransport.Listen(listenAddr, httptransport.WithProtocols(true, true, true))
	if err != nil {
		return nil, err
	}
	broker := argostest.NewMemBusBroker()
	ceProto := cloudevents.NewProtocol("urn:argos:ddd-order", nil)
	mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("argos-ddd-order", "1.0.0"))

	srv := server.New(
		server.WithTransports(httpTr, broker),
		server.WithProtocols(
			grpccodec.NewProtocol(),
			connectcodec.NewProtocol(),
			mcpProto,
			ceProto,
			httpjson.NewProtocol(), // Fallback HTTP/REST MUST be last.
		),
	)

	repo := persistence.NewMemoryRepository()
	pub := publisher.NewCloudEventsPublisher(broker, ceProto)
	cmdSvc := apporder.NewCommandService(repo, pub)
	qrySvc := apporder.NewQueryService(repo)

	if err := rpc.RegisterOrderService(srv, cmdSvc, qrySvc); err != nil {
		_ = httpTr.Close(context.Background())
		_ = broker.Close(context.Background())
		return nil, err
	}

	createdCh := make(chan string, 16)
	canceledCh := make(chan string, 16)
	if err := subscriber.RegisterOrderEventSubscriber(
		srv,
		func(id string) { createdCh <- id },
		func(id string) { canceledCh <- id },
	); err != nil {
		_ = httpTr.Close(context.Background())
		_ = broker.Close(context.Background())
		return nil, err
	}
	mcpProto.BindServer(srv)

	application := app.New(
		app.WithName("argos-ddd-order"),
		app.WithFilters(rpc.NewErrorMapper().Filters()...),
		app.WithServers(srv),
	)
	if err := application.Start(ctx); err != nil {
		_ = httpTr.Close(context.Background())
		_ = broker.Close(context.Background())
		return nil, err
	}
	if err := broker.WaitSubscriber(ctx, "*"); err != nil {
		_ = application.Shutdown(context.Background())
		return nil, err
	}

	return &dddRuntime{
		app:           application,
		httpTr:        httpTr,
		broker:        broker,
		contracts:     srv.Contracts(),
		createdEvents: createdCh,
		canceledEvts:  canceledCh,
	}, nil
}

func runDemo(ctx context.Context) (map[string]any, error) {
	rt, err := startDDDApp(ctx, "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer rt.Close(context.Background())

	httpCli := httptransport.NewClientTransport()
	defer httpCli.Close(context.Background())

	connCli := client.New(
		client.WithTarget(rt.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(connectcodec.NewProtocol()),
		client.WithContracts(rt.contracts),
		client.WithSelector(&naming.Selector{}),
	)

	created, err := client.Call[rpc.CreateOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "CreateOrder", &rpc.CreateOrderDTO{
		CustomerID: "cust-100",
		Item:       "mechanical-keyboard",
	})
	if err != nil {
		return nil, err
	}
	evCreated := <-rt.createdEvents

	canceled, err := client.Call[rpc.CancelOrderDTO, rpc.OrderViewDTO](ctx, connCli, "ddd.order.v1.OrderService", "CancelOrder", &rpc.CancelOrderDTO{
		OrderID: created.OrderID,
	})
	if err != nil {
		return nil, err
	}
	evCanceled := <-rt.canceledEvts

	return map[string]any{
		"order_id":        canceled.OrderID,
		"final_status":    canceled.Status,
		"event_created":   evCreated,
		"event_canceled":  evCanceled,
		"broker_acked":    rt.broker.AckedCount(),
	}, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := runDemo(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ddd_order demo failed: %v\n", err)
		os.Exit(1)
	}
	enc, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(enc))
}
