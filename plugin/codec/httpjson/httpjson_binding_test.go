package httpjson_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

type strictOrderReq struct {
	OrgID  string `json:"org_id"`
	Item   string `json:"item"`
	Admin  bool   `json:"admin"`
	DryRun bool   `json:"dry_run"`
}

func (r *strictOrderReq) BindParam(_ contract.ParamSource, name string, values []string) error {
	if len(values) == 0 {
		return nil
	}
	switch name {
	case "org_id":
		r.OrgID = values[0]
	case "item":
		r.Item = values[0]
	case "admin":
		r.Admin = values[0] == "true"
	case "dry_run":
		r.DryRun = values[0] == "true"
	}
	return nil
}

type staticHeadPS struct {
	head transport.StreamHead
}

func (s *staticHeadPS) Context() context.Context                              { return context.Background() }
func (s *staticHeadPS) Head() transport.StreamHead                            { return s.head }
func (s *staticHeadPS) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *staticHeadPS) ReadPacket(context.Context) (*transport.Packet, error) { return nil, nil }
func (s *staticHeadPS) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *staticHeadPS) Trailers() message.Metadata                            { return nil }
func (s *staticHeadPS) WriteTrailers(message.Metadata) error                  { return nil }
func (s *staticHeadPS) CloseWrite() error                                     { return nil }
func (s *staticHeadPS) Close() error                                          { return nil }

func TestHTTPJSONBindsOnlyDeclaredParamsAndPathWinsOnConflict(t *testing.T) {
	t.Parallel()

	contracts := contract.NewRegistry()
	op := &contract.Operation{
		Service: "acme.order.v1.OrderService",
		Name:    "CreateOrder",
		Pattern: contract.PatternUnary,
		HTTP: &contract.HTTPBinding{
			Method: "POST",
			Path:   "/v1/orgs/{org_id}/orders",
			Params: []contract.ParamBinding{
				// Deliberately put ParamPath BEFORE ParamQuery to verify path STILL wins.
				{Name: "org_id", Field: "OrgID", Source: contract.ParamPath, Required: true},
				{Name: "org_id", Field: "OrgID", Source: contract.ParamQuery},
				{Name: "dry_run", Field: "DryRun", Source: contract.ParamQuery},
			},
		},
	}
	if err := contracts.Register(&contract.OperationSpec{
		Operation:  op,
		NewRequest: func() any { return new(strictOrderReq) },
	}); err != nil {
		t.Fatal(err)
	}

	reg := codec.NewRegistry()
	reg.DefaultSerializer = jsoncodec.Serializer{}
	reg.RegisterSerializer(jsoncodec.Serializer{})

	ps := &staticHeadPS{head: transport.StreamHead{
		Method: "POST",
		Path:   "/v1/orgs/path-org/orders",
		Query: map[string][]string{
			"org_id":  {"query-org"},
			"dry_run": {"true"},
			"admin":   {"true"}, // UNDECLARED: must NOT override body
			"item":    {"evil"}, // UNDECLARED: must NOT override body
		},
		Headers: message.Metadata{
			"content-type": {"application/json"},
			"admin":        {"true"}, // UNDECLARED header: must NOT override body
		},
	}}
	pkt := &transport.Packet{
		Payload: []byte(`{"org_id":"body-org","item":"book","admin":false,"dry_run":false}`),
	}

	env, _, err := httpjson.EnvelopeCodec{}.DecodeRequest(t.Context(), ps, pkt, contracts, reg)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	got := env.Body.(*strictOrderReq)
	if got.OrgID != "path-org" {
		t.Fatalf("path param must win over body/query: got OrgID=%q, want path-org", got.OrgID)
	}
	if !got.DryRun {
		t.Fatalf("declared query param dry_run should bind: got %v", got.DryRun)
	}
	if got.Admin {
		t.Fatalf("undeclared query/header admin must NOT override body")
	}
	if got.Item != "book" {
		t.Fatalf("undeclared query item must NOT override body: got %q, want book", got.Item)
	}

	// Untyped map path: undeclared query must NOT override body, path still wins.
	untypedContracts := contract.NewRegistry()
	if err := untypedContracts.Register(&contract.OperationSpec{
		Operation: op,
	}); err != nil {
		t.Fatal(err)
	}
	envMap, _, err := httpjson.EnvelopeCodec{}.DecodeRequest(t.Context(), ps, pkt, untypedContracts, reg)
	if err != nil {
		t.Fatalf("DecodeRequest untyped: %v", err)
	}
	m := envMap.Body.(map[string]any)
	if m["org_id"] != "path-org" || m["item"] != "book" || m["admin"] != false || m["dry_run"] != "true" {
		t.Fatalf("untyped binding mismatch: %+v", m)
	}
}
