package httpjson_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

type plainTextSer struct{}

func (plainTextSer) Name() string               { return "text" }
func (plainTextSer) ContentType() string        { return "text/plain" }
func (plainTextSer) Marshal(any) ([]byte, error) { return []byte("ok"), nil }
func (plainTextSer) Unmarshal([]byte, any) error { return nil }

func TestHTTPJSONFallbackPOSTOnlyNonMCPAndJSONContentType(t *testing.T) {
	t.Parallel()

	contracts := contract.NewRegistry()
	declaredOp := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "CreateOrder",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "PUT", Path: "/v1/orders"},
	}
	undeclaredOp := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "ListOrders",
		Pattern: contract.PatternUnary,
	}
	mcpOp := &contract.Operation{
		Service: "_mcp",
		Name:    "initialize",
		Pattern: contract.PatternUnary,
	}
	mcpStreamOp := &contract.Operation{
		Service: "_mcp",
		Name:    "notifications/stream",
		Pattern: contract.PatternServerStream,
	}
	for _, op := range []*contract.Operation{declaredOp, undeclaredOp, mcpOp, mcpStreamOp} {
		if err := contracts.Register(&contract.OperationSpec{Operation: op}); err != nil {
			t.Fatal(err)
		}
	}

	reg := codec.NewRegistry()
	reg.DefaultSerializer = jsoncodec.Serializer{}
	reg.RegisterSerializer(jsoncodec.Serializer{})
	reg.RegisterSerializer(plainTextSer{})

	c := httpjson.EnvelopeCodec{}

	// GET fallback must be rejected with CodeNotFound.
	_, _, err := c.DecodeRequest(t.Context(), &staticHeadPS{head: transport.StreamHead{
		Method:  http.MethodGet,
		Path:    "/acme.order.v1.OrderService/ListOrders",
		Headers: message.Metadata{"content-type": {"application/json"}},
	}}, &transport.Packet{}, contracts, reg)
	if errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("GET fallback error code = %v, want CodeNotFound", errors.CodeOf(err))
	}

	// _mcp/* paths must be rejected with CodeNotFound even on POST.
	for _, p := range []string{"/_mcp/initialize", "/_mcp/notifications/stream"} {
		_, _, err := c.DecodeRequest(t.Context(), &staticHeadPS{head: transport.StreamHead{
			Method:  http.MethodPost,
			Path:    p,
			Headers: message.Metadata{"content-type": {"application/json"}},
		}}, &transport.Packet{Payload: []byte(`{}`)}, contracts, reg)
		if errors.CodeOf(err) != errors.CodeNotFound {
			t.Fatalf("POST %s error code = %v, want CodeNotFound", p, errors.CodeOf(err))
		}
	}

	// POST fallback with non-empty body and non-JSON content-type must return CodeInvalidArgument / HTTP 415.
	_, _, err = c.DecodeRequest(t.Context(), &staticHeadPS{head: transport.StreamHead{
		Method:  http.MethodPost,
		Path:    "/acme.order.v1.OrderService/ListOrders",
		Headers: message.Metadata{"content-type": {"text/plain"}},
	}}, &transport.Packet{Payload: []byte(`hello`)}, contracts, reg)
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("non-JSON fallback POST error code = %v, want CodeInvalidArgument", errors.CodeOf(err))
	}
	respPkt, encErr := c.EncodeResponse(t.Context(), nil, err, nil, reg)
	if encErr != nil || respPkt.Attrs["http.status"] != "415" {
		t.Fatalf("expected HTTP 415 for non-JSON fallback POST, got pkt=%+v err=%v", respPkt, encErr)
	}

	// POST fallback works for both declared (PUT /v1/orders) and undeclared operations with application/json or +json.
	for _, tc := range []struct {
		path string
		ct   string
	}{
		{"/acme.order.v1.OrderService/CreateOrder", "application/json"},
		{"/acme.order.v1.OrderService/ListOrders", "application/merge-patch+json; charset=utf-8"},
	} {
		env, _, err := c.DecodeRequest(t.Context(), &staticHeadPS{head: transport.StreamHead{
			Method:  http.MethodPost,
			Path:    tc.path,
			Headers: message.Metadata{"content-type": {tc.ct}},
		}}, &transport.Packet{Payload: []byte(`{"item":"book"}`)}, contracts, reg)
		if err != nil {
			t.Fatalf("POST fallback %s (%s) failed: %v", tc.path, tc.ct, err)
		}
		if env.Service != "acme.order.v1.OrderService" {
			t.Fatalf("unexpected service %q", env.Service)
		}
	}
}

func TestHTTPJSONBodylessDeleteAndPathParamValidation(t *testing.T) {
	t.Parallel()

	c := httpjson.EnvelopeCodec{}

	delSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "DeleteAll",
			Pattern: contract.PatternUnary,
			HTTP:    &contract.HTTPBinding{Method: http.MethodDelete, Path: "/v1/orders"},
		},
	}
	pkt, err := c.EncodeRequest(t.Context(), &message.Envelope{
		Service: delSpec.Operation.Service,
		Method:  delSpec.Operation.Name,
		Body:    nil,
	}, delSpec, nil)
	if err != nil {
		t.Fatalf("bodyless DELETE EncodeRequest failed: %v", err)
	}
	if pkt.Attrs["http.no_body"] != "true" {
		t.Fatalf("expected http.no_body=true on bodyless DELETE, got attrs=%+v", pkt.Attrs)
	}

	pathSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetOrder",
			Pattern: contract.PatternUnary,
			HTTP: &contract.HTTPBinding{
				Method: http.MethodGet,
				Path:   "/v1/orgs/{org_id}/orders/{id}",
				Params: []contract.ParamBinding{
					{Name: "org_id", Field: "OrgID", Source: contract.ParamPath, Required: true},
					{Name: "id", Field: "ID", Source: contract.ParamPath, Required: true},
				},
			},
		},
	}

	badBodies := []struct {
		name string
		body any
	}{
		{"nil body unexpanded", nil},
		{"missing required field", map[string]any{"org_id": "acme"}},
		{"empty required string", map[string]any{"org_id": "", "id": "1"}},
		{"dot segment", map[string]any{"org_id": ".", "id": "1"}},
		{"dotdot segment", map[string]any{"org_id": "acme", "id": ".."}},
		{"raw slash", map[string]any{"org_id": "acme/evil", "id": "1"}},
		{"encoded slash lower", map[string]any{"org_id": "acme%2fevil", "id": "1"}},
		{"encoded slash upper", map[string]any{"org_id": "acme%2Fevil", "id": "1"}},
	}
	for _, tc := range badBodies {
		if _, err := c.EncodeRequest(t.Context(), &message.Envelope{
			Service: pathSpec.Operation.Service,
			Method:  pathSpec.Operation.Name,
			Body:    tc.body,
		}, pathSpec, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Errorf("%s: expected CodeInvalidArgument, got %v", tc.name, err)
		}
	}

	// Undeclared template expansion must also reject traversal and unexpanded segments.
	tmplSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetItem",
			Pattern: contract.PatternUnary,
			HTTP:    &contract.HTTPBinding{Method: http.MethodGet, Path: "/v1/items/{id}"},
		},
	}
	for _, body := range []any{
		map[string]any{},
		map[string]any{"id": ".."},
		map[string]any{"id": "a/b"},
		map[string]any{"id": "a%2Fb"},
	} {
		if _, err := c.EncodeRequest(t.Context(), &message.Envelope{Body: body}, tmplSpec, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Errorf("template %v: expected CodeInvalidArgument, got %v", body, err)
		}
	}
}

func TestHTTPJSONPrepareStreamHead(t *testing.T) {
	t.Parallel()

	proto := httpjson.NewProtocol(httpjson.WithClientSSE())
	shp, ok := proto.Codec().(codec.StreamHeadPreparer)
	if !ok {
		t.Fatal("httpjson EnvelopeCodec must implement codec.StreamHeadPreparer")
	}

	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "WatchOrder",
			Pattern: contract.PatternServerStream,
			HTTP: &contract.HTTPBinding{
				Method: http.MethodGet,
				Path:   "/v1/orgs/{org_id}/watch",
				Params: []contract.ParamBinding{
					{Name: "org_id", Field: "OrgID", Source: contract.ParamPath, Required: true},
					{Name: "cursor", Field: "Cursor", Source: contract.ParamQuery},
					{Name: "x-tenant", Field: "Tenant", Source: contract.ParamHeader},
				},
			},
		},
	}

	var head transport.StreamHead
	err := shp.PrepareStreamHead(context.Background(), &message.Envelope{
		Service: spec.Operation.Service,
		Method:  spec.Operation.Name,
		Body: map[string]any{
			"org_id": "acme",
			"cursor": "42",
			"tenant": "t-1",
		},
		Meta: message.Metadata{"authorization": {"Bearer tok"}},
	}, spec, proto.CodecRegistry(), &head)
	if err != nil {
		t.Fatalf("PrepareStreamHead failed: %v", err)
	}
	if head.Method != http.MethodGet || head.Path != "/v1/orgs/acme/watch" {
		t.Fatalf("unexpected head method/path: %s %s", head.Method, head.Path)
	}
	if q := url.Values(head.Query).Get("cursor"); q != "42" {
		t.Fatalf("query cursor = %q, want 42", q)
	}
	if head.Headers.Get("accept") != "text/event-stream" {
		t.Fatalf("accept = %q, want text/event-stream", head.Headers.Get("accept"))
	}
	if head.Headers.Get("x-tenant") != "t-1" || head.Headers.Get("authorization") != "Bearer tok" {
		t.Fatalf("unexpected headers: %+v", head.Headers)
	}
	if head.Attrs["http.no_body"] != "true" {
		t.Fatalf("expected http.no_body=true for GET stream head, got %+v", head.Attrs)
	}

	// Nil body still sets SSE accept header and http.no_body for GET.
	var nilBodyHead transport.StreamHead
	if err := shp.PrepareStreamHead(context.Background(), &message.Envelope{
		Service: spec.Operation.Service,
		Method:  spec.Operation.Name,
	}, spec, proto.CodecRegistry(), &nilBodyHead); err != nil {
		t.Fatalf("PrepareStreamHead nil body failed: %v", err)
	}
	if nilBodyHead.Headers.Get("accept") != "text/event-stream" || nilBodyHead.Attrs["http.no_body"] != "true" {
		t.Fatalf("unexpected nil-body head: %+v", nilBodyHead)
	}
}
