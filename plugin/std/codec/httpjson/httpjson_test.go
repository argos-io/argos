package httpjson_test

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	gzipcodec "github.com/argos-io/argos/plugin/std/codec/gzip"
	"github.com/argos-io/argos/plugin/std/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/std/codec/json"
	httptransport "github.com/argos-io/argos/plugin/std/transport/http"
	"github.com/argos-io/argos/testing/argostest"
)

type createOrderReq struct {
	OrgID     string `json:"org_id"`
	DryRun    bool   `json:"dry_run"`
	TraceTag  string `json:"trace_tag"`
	Item      string `json:"item"`
	Quantity  int    `json:"quantity"`
}

func (r *createOrderReq) BindParam(source contract.ParamSource, name string, values []string) error {
	if len(values) == 0 {
		return nil
	}
	switch source {
	case contract.ParamPath:
		if name == "org_id" {
			r.OrgID = values[0]
		}
	case contract.ParamQuery:
		if name == "dry_run" {
			b, err := strconv.ParseBool(values[0])
			if err != nil {
				return err
			}
			r.DryRun = b
		}
	case contract.ParamHeader:
		if name == "x-trace-tag" {
			r.TraceTag = values[0]
		}
	}
	return nil
}

type orderResp struct {
	ID       string `json:"id"`
	OrgID    string `json:"org_id"`
	DryRun   bool   `json:"dry_run"`
	TraceTag string `json:"trace_tag"`
	Item     string `json:"item"`
}

type getOrderReq struct {
	OrgID string `json:"org_id"`
	ID    string `json:"id"`
}

func (r *getOrderReq) BindParam(source contract.ParamSource, name string, values []string) error {
	if len(values) == 0 || source != contract.ParamPath {
		return nil
	}
	switch name {
	case "org_id":
		r.OrgID = values[0]
	case "id":
		r.ID = values[0]
	}
	return nil
}

func TestHTTPJSONParamBinderGzipErrorsAndSSE(t *testing.T) {
	t.Parallel()

	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer httpSrv.Close(context.Background())

	reg := codec.NewRegistry()
	reg.DefaultSerializer = jsoncodec.Serializer{}
	reg.RegisterSerializer(jsoncodec.Serializer{})
	reg.RegisterCompressor(gzipcodec.Compressor{})
	reg.DefaultCompressor = gzipcodec.Compressor{}

	proto := httpjson.NewProtocol(httpjson.WithRegistry(reg))

	postOp := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "CreateOrder",
		Pattern: contract.PatternUnary,
		HTTP: &contract.HTTPBinding{
			Method: "POST",
			Path:   "/v1/orgs/{org_id}/orders",
			Params: []contract.ParamBinding{
				{Name: "org_id", Field: "OrgID", Source: contract.ParamPath, Required: true},
				{Name: "dry_run", Field: "DryRun", Source: contract.ParamQuery},
				{Name: "x-trace-tag", Field: "TraceTag", Source: contract.ParamHeader},
			},
		},
	}

	getOp := &contract.Operation{
		Service:    "acme.order.v1.OrderService",
		Name:       "GetOrder",
		Pattern:    contract.PatternUnary,
		Idempotent: true,
		HTTP: &contract.HTTPBinding{
			Method: "GET",
			Path:   "/v1/orgs/{org_id}/orders/{id}",
			Params: []contract.ParamBinding{
				{Name: "org_id", Field: "OrgID", Source: contract.ParamPath, Required: true},
				{Name: "id", Field: "ID", Source: contract.ParamPath, Required: true},
			},
		},
	}

	streamOp := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "WatchOrder",
		Pattern: contract.PatternServerStream,
		HTTP: &contract.HTTPBinding{
			Method: "POST",
			Path:   "/v1/orders/watch",
		},
	}

	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(proto),
	)

	_ = server.RegisterTypedUnary(srv, postOp, func(_ context.Context, req *createOrderReq) (*orderResp, error) {
		if req.Quantity <= 0 {
			return nil, errors.New(errors.CodeInvalidArgument, "quantity must be positive").
				WithRemediation("Set quantity >= 1.")
		}
		return &orderResp{
			ID:       "ord-100",
			OrgID:    req.OrgID,
			DryRun:   req.DryRun,
			TraceTag: req.TraceTag,
			Item:     req.Item,
		}, nil
	})
	_ = server.RegisterTypedUnary(srv, getOp, func(_ context.Context, req *getOrderReq) (*orderResp, error) {
		if req.ID == "missing" {
			return nil, errors.New(errors.CodeNotFound, "order not found")
		}
		return &orderResp{ID: req.ID, OrgID: req.OrgID, Item: "book"}, nil
	})
	_ = srv.RegisterStream(&contract.OperationSpec{
		Operation:   streamOp,
		NewRequest:  func() any { return new(getOrderReq) },
		NewResponse: func() any { return new(orderResp) },
	}, func(_ context.Context, s pipeline.Stream) error {
		reqEnv, err := s.Recv()
		if err != nil {
			return err
		}
		r := reqEnv.Body.(*getOrderReq)
		for step := 1; step <= 3; step++ {
			if err := s.Send(&message.Envelope{
				Meta: message.Metadata{
					"sse.event": []string{"status"},
					"sse.id":    []string{strconv.Itoa(step)},
				},
				Body: &orderResp{ID: r.ID, Item: fmt.Sprintf("step-%d", step)},
			}); err != nil {
				return err
			}
		}
		return nil
	})

	// Conformance check on httpjson codec directly.
	argostest.VerifyCodec(t, httpjson.NewProtocol(), &contract.OperationSpec{
		Operation:   postOp,
		NewRequest:  func() any { return new(createOrderReq) },
		NewResponse: func() any { return new(orderResp) },
	}, &message.Envelope{
		Service: postOp.Service,
		Method:  postOp.Name,
		Pattern: message.PatternUnary,
		Body:    &createOrderReq{OrgID: "o1", Item: "pen", Quantity: 2},
	}, &message.Envelope{
		Service: postOp.Service,
		Method:  postOp.Name,
		Pattern: message.PatternUnary,
		Body:    &orderResp{ID: "ord-1", OrgID: "o1"},
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	httpCli := httptransport.NewClientTransport()
	defer httpCli.Close(context.Background())

	cli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(proto),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	// 1. POST with Path + Query + Header + Gzip JSON body
	resp, err := client.Call[createOrderReq, orderResp](ctx, cli, postOp.Service, postOp.Name, &createOrderReq{
		OrgID:    "acme",
		DryRun:   true,
		Item:     "laptop",
		Quantity: 1,
	}, client.WithMeta(message.Metadata{"x-trace-tag": []string{"tag-99"}}))
	if err != nil {
		t.Fatalf("POST CreateOrder failed: %v", err)
	}
	if resp.OrgID != "acme" || !resp.DryRun || resp.TraceTag != "tag-99" || resp.Item != "laptop" {
		t.Fatalf("multi-source binding mismatch: %+v", resp)
	}

	// 2. GET with Path Params
	got, err := client.Call[getOrderReq, orderResp](ctx, cli, getOp.Service, getOp.Name, &getOrderReq{
		OrgID: "acme",
		ID:    "ord-77",
	})
	if err != nil || got.OrgID != "acme" || got.ID != "ord-77" {
		t.Fatalf("GET GetOrder failed: %v resp=%+v", err, got)
	}

	// 3. Error mapping (CodeNotFound -> HTTP 404 -> CodeNotFound)
	_, err = client.Call[getOrderReq, orderResp](ctx, cli, getOp.Service, getOp.Name, &getOrderReq{
		OrgID: "acme",
		ID:    "missing",
	})
	if errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound, got %v", err)
	}

	// 4. SSE ServerStream
	sseCli := client.New(
		client.WithTarget(httpSrv.Addr()),
		client.WithTransport(httpCli),
		client.WithProtocol(httpjson.NewProtocol(httpjson.WithClientSSE())),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)
	stream, err := sseCli.OpenStream(ctx, streamOp.Service, streamOp.Name, nil)
	if err != nil {
		t.Fatalf("OpenStream SSE failed: %v", err)
	}
	if err := stream.Send(&message.Envelope{
		Service: streamOp.Service,
		Method:  streamOp.Name,
		Body:    &getOrderReq{ID: "ord-stream"},
	}); err != nil {
		t.Fatalf("SSE Send failed: %v", err)
	}
	_ = stream.CloseSend()

	var events []string
	for {
		ev, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("SSE Recv failed: %v", err)
		}
		r := ev.Body.(*orderResp)
		events = append(events, fmt.Sprintf("%s:%s", ev.Meta.Get("sse.event"), r.Item))
	}
	if len(events) != 3 || events[0] != "status:step-1" || events[2] != "status:step-3" {
		t.Fatalf("unexpected SSE events: %v", events)
	}
}
