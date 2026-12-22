package contract_test

import (
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestRadixTrieLiteralBacktrackingAndServerStreamToolExposed(t *testing.T) {
	t.Parallel()

	reg := contract.NewRegistry()
	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "items.Svc",
		Name:    "GetSub",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/items/{id}/sub"},
	}}); err != nil {
		t.Fatalf("register GetSub: %v", err)
	}
	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "items.Svc",
		Name:    "GetSpecial",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/items/special"},
	}}); err != nil {
		t.Fatalf("register GetSpecial: %v", err)
	}
	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "items.Svc",
		Name:    "GetSpecialSub",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/items/special/sub"},
	}}); err != nil {
		t.Fatalf("register GetSpecialSub: %v", err)
	}

	spec, params, ok := reg.MatchHTTPRoute("GET", "/v1/items/special/sub")
	if !ok || spec.Operation.Name != "GetSpecialSub" || len(params) != 0 {
		t.Fatalf("MatchHTTP special/sub = (%v, %v, %v), want GetSpecialSub with no params", spec, params, ok)
	}

	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "orders.Svc",
		Name:    "Bulk",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/orders/bulk"},
	}}); err != nil {
		t.Fatalf("register Bulk: %v", err)
	}
	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{
		Service: "orders.Svc",
		Name:    "OrderSub",
		Pattern: contract.PatternUnary,
		HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/orders/{id}/sub"},
	}}); err != nil {
		t.Fatalf("register OrderSub: %v", err)
	}

	spec, params, ok = reg.MatchHTTPRoute("GET", "/v1/orders/bulk/sub")
	if !ok || spec.Operation.Name != "OrderSub" || params["id"] != "bulk" {
		t.Fatalf("MatchHTTP backtrack = (%v, %v, %v), want OrderSub with id=bulk", spec, params, ok)
	}

	streamOp := &contract.Operation{
		Service: "items.Svc",
		Name:    "Watch",
		Pattern: contract.PatternServerStream,
		Tool:    contract.ToolAnnotations{StreamMode: "collect_array"},
	}
	if !streamOp.IsToolExposed() {
		t.Fatal("ServerStream with stream_mode=collect_array must be tool-exposed")
	}
	streamLast := &contract.Operation{
		Service: "items.Svc",
		Name:    "WatchLast",
		Pattern: contract.PatternServerStream,
		Tool:    contract.ToolAnnotations{StreamMode: "collect_last"},
	}
	if !streamLast.IsToolExposed() {
		t.Fatal("ServerStream with stream_mode=collect_last must be tool-exposed")
	}
	streamHidden := &contract.Operation{
		Service: "items.Svc",
		Name:    "WatchHidden",
		Pattern: contract.PatternServerStream,
		Tool:    contract.ToolAnnotations{StreamMode: "collect_array", Hidden: true},
	}
	if streamHidden.IsToolExposed() {
		t.Fatal("hidden ServerStream must not be tool-exposed")
	}
}
