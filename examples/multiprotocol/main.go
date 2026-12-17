// Command multiprotocol demonstrates exposing ONE Argos business service over
// Native Connect RPC, Native gRPC / gRPC-Web, HTTP/REST + SSE, and MCP Streamable HTTP
// on a single HTTP port, managed by *app.App with zero-config defaults, optional YAML
// (--config), and CLI flag (--set / flags) overrides alongside an isolated Admin
// introspection server.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/admin"
	connectcodec "github.com/argos-io/argos/plugin/codec/connect"
	grpccodec "github.com/argos-io/argos/plugin/codec/grpc"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	"github.com/argos-io/argos/plugin/codec/mcp"
	yamlconfig "github.com/argos-io/argos/plugin/config/yaml"
	"github.com/argos-io/argos/plugin/governance/recovery"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

// CreateOrderRequest demonstrates zero-reflection HTTP path binding and validation.
type CreateOrderRequest struct {
	OrgID string `json:"org_id"`
	Item  string `json:"item"`
}

var _ codec.ParamBinder = (*CreateOrderRequest)(nil)

func (r *CreateOrderRequest) BindParam(src contract.ParamSource, name string, values []string) error {
	if r == nil || len(values) == 0 {
		return nil
	}
	if src == contract.ParamPath && strings.EqualFold(name, "org_id") {
		r.OrgID = values[0]
	}
	return nil
}

func (r *CreateOrderRequest) Validate() error {
	if r == nil || strings.TrimSpace(r.OrgID) == "" {
		return errors.New(errors.CodeInvalidArgument, "org_id is required").
			WithDomain(errors.DomainBusiness).
			WithRemediation("Provide a non-empty org_id in the URL path or request body.")
	}
	if strings.TrimSpace(r.Item) == "" {
		return errors.New(errors.CodeInvalidArgument, "item is required").
			WithDomain(errors.DomainBusiness).
			WithRemediation("Provide a non-empty item name.")
	}
	return nil
}

// CreateOrderResponse is shared across Connect, gRPC / gRPC-Web, HTTP/REST, and MCP callers.
type CreateOrderResponse struct {
	OrderID  string `json:"order_id"`
	OrgID    string `json:"org_id"`
	Item     string `json:"item"`
	Protocol string `json:"protocol"`
}

type runningExample struct {
	app       *app.App
	bizTr     *httptransport.ServerTransport
	srv       *server.Server
	adm       *admin.Server
	contracts *contract.Registry
}

func (r *runningExample) BizAddr() string {
	if r.bizTr == nil {
		return ""
	}
	return r.bizTr.Addr()
}

func (r *runningExample) AdminAddr() string {
	if r.adm == nil {
		return ""
	}
	return r.adm.Addr()
}

func (r *runningExample) Close(ctx context.Context) error {
	return r.app.Shutdown(ctx)
}

func startExample(ctx context.Context, args []string, logOut io.Writer) (*runningExample, error) {
	if logOut == nil {
		logOut = os.Stdout
	}
	logger := slog.New(slog.NewTextHandler(logOut, nil))

	cfgStore := config.NewStore()
	cfgStore.RegisterSchema(
		config.FieldMeta{
			Path:        "server.listen",
			Type:        "string",
			Default:     "127.0.0.1:8080",
			Description: "Single business HTTP listener for Connect, gRPC / gRPC-Web, REST+SSE, and MCP",
			Mutability:  config.MutabilityStatic,
		},
		config.FieldMeta{
			Path:        "admin.listen",
			Type:        "string",
			Default:     "127.0.0.1:9090",
			Description: "Isolated Admin health and introspection listener",
			Mutability:  config.MutabilityStatic,
		},
	)

	cfgPath, err := cfgStore.LoadFlags(args)
	if err != nil {
		return nil, err
	}
	if cfgPath != "" {
		if err := cfgStore.LoadFile(yamlconfig.Parser{}, cfgPath); err != nil {
			return nil, err
		}
	}

	listenAddr := cfgStore.Sub("server").String("listen", "127.0.0.1:8080")
	adminAddr := cfgStore.Sub("admin").String("listen", "127.0.0.1:9090")

	bizTr, err := httptransport.Listen(listenAddr, httptransport.WithProtocols(true, true, true))
	if err != nil {
		return nil, err
	}

	mcpProto := mcp.NewStreamableHTTPProtocol(mcp.WithServerInfo("argos-orders-example", "1.0.0"))
	auditFilter := pipeline.FilterSpec{
		Name:     "audit-header",
		Plugin:   "example/audit",
		Priority: pipeline.PriorityBusiness,
		Stages:   []pipeline.Stage{pipeline.StageServer},
		Interceptor: pipeline.FuncInterceptor{
			Unary: func(next pipeline.Handler) pipeline.Handler {
				return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
					resp, err := next(ctx, req)
					if resp != nil {
						resp.Meta = message.EnsureMetadata(resp.Meta)
						resp.Meta.Set("x-argos-example", "multiprotocol")
					}
					return resp, err
				}
			},
		},
	}

	srv := server.New(
		server.WithTransports(bizTr),
		server.WithProtocols(
			grpccodec.NewProtocol(),
			connectcodec.NewProtocol(),
			mcpProto,
			httpjson.NewProtocol(), // Must be last: matches general HTTP/REST & SSE paths.
		),
		server.WithInterceptors(recovery.New(logger)),
		server.WithFilters(auditFilter),
	)

	createOp := &contract.Operation{
		Service:     "acme.order.v1.OrderService",
		Name:        "CreateOrder",
		Description: "Create an order via Connect, native gRPC / gRPC-Web, HTTP/REST, or MCP",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectMutating,
		Idempotent:  true,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orgs/{org_id}/orders"},
		InputSchema: json.RawMessage(`{"type":"object","required":["org_id","item"],"properties":{"org_id":{"type":"string"},"item":{"type":"string"}}}`),
	}
	if err := server.RegisterTypedUnary(srv, createOp, func(ctx context.Context, req *CreateOrderRequest) (*CreateOrderResponse, error) {
		if err := req.Validate(); err != nil {
			return nil, err
		}
		protoName := "unknown"
		if ci, ok := pipeline.CallInfoFromContext(ctx); ok && ci.Protocol != "" {
			protoName = ci.Protocol
		}
		return &CreateOrderResponse{
			OrderID:  "ord-" + req.OrgID + "-001",
			OrgID:    req.OrgID,
			Item:     req.Item,
			Protocol: protoName,
		}, nil
	}); err != nil {
		_ = bizTr.Close(context.Background())
		return nil, err
	}

	watchOp := &contract.Operation{
		Service:     "acme.order.v1.OrderService",
		Name:        "WatchOrders",
		Description: "Stream order lifecycle updates (SSE or RPC ServerStream)",
		Pattern:     contract.PatternServerStream,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orders/watch"},
		InputSchema: json.RawMessage(`{"type":"object","properties":{"org_id":{"type":"string"},"item":{"type":"string"}}}`),
	}
	if err := srv.RegisterStream(&contract.OperationSpec{
		Operation:   watchOp,
		NewRequest:  func() any { return new(CreateOrderRequest) },
		NewResponse: func() any { return new(CreateOrderResponse) },
	}, func(_ context.Context, s pipeline.Stream) error {
		req, err := s.Recv()
		if err != nil {
			return err
		}
		r, _ := req.Body.(*CreateOrderRequest)
		if r == nil {
			r = &CreateOrderRequest{OrgID: "default", Item: "watch"}
		}
		return s.Send(&message.Envelope{
			Meta: message.Metadata{"sse.event": []string{"order.created"}},
			Body: &CreateOrderResponse{
				OrderID:  "ord-stream-001",
				OrgID:    r.OrgID,
				Item:     r.Item,
				Protocol: "stream",
			},
		})
	}); err != nil {
		_ = bizTr.Close(context.Background())
		return nil, err
	}

	mcpProto.BindServer(srv)

	var (
		application *app.App
		admSrv      *admin.Server
	)
	admDesc := &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindAdmin, Name: "http"},
		Version:     "0.1.0",
		Description: "Isolated Admin health and introspection listener",
		New: func(_ context.Context, _ config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			admSrv = admin.NewServer(admin.Options{
				ListenAddr:  adminAddr,
				App:         application,
				EnablePprof: true,
			})
			return admSrv, nil
		},
	}

	application = app.New(
		app.WithName("argos-multiprotocol-example"),
		app.WithVersion("0.1.0"),
		app.WithConfig(cfgStore),
		app.WithPluginDescriptors(admDesc),
		app.WithServers(srv),
	)

	if err := application.Start(ctx); err != nil {
		_ = bizTr.Close(context.Background())
		return nil, err
	}

	return &runningExample{
		app:       application,
		bizTr:     bizTr,
		srv:       srv,
		adm:       admSrv,
		contracts: srv.Contracts(),
	}, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ex, err := startExample(ctx, os.Args[1:], os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start multiprotocol example: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Argos multiprotocol server listening on http://%s (admin: http://%s)\n", ex.BizAddr(), ex.AdminAddr())

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ex.Close(shutCtx); err != nil {
		fmt.Fprintf(os.Stderr, "shutdown error: %v\n", err)
		os.Exit(1)
	}
}
