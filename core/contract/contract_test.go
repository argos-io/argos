package contract_test

import (
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestRegistryRoutesAndMCPExposureRules(t *testing.T) {
	t.Parallel()

	reg := contract.NewRegistry()
	if err := reg.Register(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetOrder",
			Pattern: contract.PatternUnary,
			HTTP: &contract.HTTPBinding{
				Method: "GET",
				Path:   "/v1/orgs/{org_id}/orders/{id}",
			},
		},
	}); err != nil {
		t.Fatalf("Register GetOrder failed: %v", err)
	}

	if err := reg.Register(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetSpecialOrder",
			Pattern: contract.PatternUnary,
			HTTP: &contract.HTTPBinding{
				Method: "GET",
				Path:   "/v1/orgs/{org_id}/orders/special",
			},
		},
	}); err != nil {
		t.Fatalf("Register GetSpecialOrder failed: %v", err)
	}

	// Literal segment must take precedence over parameterized segment.
	spec, params, ok := reg.MatchHTTPRoute("GET", "/v1/orgs/org-42/orders/special")
	if !ok || spec.Operation.Name != "GetSpecialOrder" || params["org_id"] != "org-42" {
		t.Fatalf("expected GetSpecialOrder literal priority, got spec=%v params=%v ok=%v", spec, params, ok)
	}

	spec, params, ok = reg.MatchHTTPRoute("GET", "/v1/orgs/org-42/orders/ord-99")
	if !ok || spec.Operation.Name != "GetOrder" || params["id"] != "ord-99" {
		t.Fatalf("expected GetOrder parametric match, got spec=%v params=%v ok=%v", spec, params, ok)
	}

	// MCP Exposure rules:
	unaryDefault := &contract.Operation{Pattern: contract.PatternUnary}
	if !unaryDefault.IsToolExposed() {
		t.Fatalf("Unary must default to exposed")
	}
	unaryHidden := &contract.Operation{Pattern: contract.PatternUnary, Tool: contract.ToolAnnotations{Hidden: true}}
	if unaryHidden.IsToolExposed() {
		t.Fatalf("Unary with Hidden=true must not be exposed")
	}
	streamDefault := &contract.Operation{Pattern: contract.PatternServerStream}
	if streamDefault.IsToolExposed() {
		t.Fatalf("Streaming must default to hidden")
	}
	exposed := true
	streamOptIn := &contract.Operation{Pattern: contract.PatternServerStream, Tool: contract.ToolAnnotations{Exposed: &exposed}}
	if !streamOptIn.IsToolExposed() {
		t.Fatalf("Streaming with explicit Exposed=true should be exposed")
	}
}

func TestRegistryUnregisterAndPrune(t *testing.T) {
	t.Parallel()

	reg := contract.NewRegistry()
	if reg.Unregister("acme.v1.Svc", "Missing") {
		t.Fatal("expected Unregister on missing op to return false")
	}

	specA := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetOrder",
			Pattern: contract.PatternUnary,
			HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/orgs/{org_id}/orders/{id}"},
		},
	}
	specB := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetSpecialOrder",
			Pattern: contract.PatternUnary,
			HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/orgs/{org_id}/orders/special"},
		},
	}
	specS := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "WatchOrders",
			Pattern: contract.PatternServerStream,
		},
	}
	for _, sp := range []*contract.OperationSpec{specA, specB, specS} {
		if err := reg.Register(sp); err != nil {
			t.Fatalf("Register %s failed: %v", sp.Operation.Name, err)
		}
	}

	if !reg.Unregister("acme.order.v1.OrderService", "GetOrder") {
		t.Fatal("expected Unregister(GetOrder) to return true")
	}
	if reg.Unregister("acme.order.v1.OrderService", "GetOrder") {
		t.Fatal("expected second Unregister(GetOrder) to return false")
	}
	if _, ok := reg.LookupOperation("acme.order.v1.OrderService", "GetOrder"); ok {
		t.Fatal("GetOrder must be gone from LookupOperation")
	}
	if _, _, ok := reg.MatchHTTPRoute("GET", "/v1/orgs/org-1/orders/ord-99"); ok {
		t.Fatal("GetOrder HTTP route must no longer match")
	}
	// Sibling route sharing prefix must remain intact.
	if sp, params, ok := reg.MatchHTTPRoute("GET", "/v1/orgs/org-1/orders/special"); !ok || sp.Operation.Name != "GetSpecialOrder" || params["org_id"] != "org-1" {
		t.Fatalf("sibling route damaged: ok=%v sp=%v params=%v", ok, sp, params)
	}
	// Re-registering the same operation and route shape must succeed.
	if err := reg.Register(&contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "acme.order.v1.OrderService",
			Name:    "GetOrder",
			Pattern: contract.PatternUnary,
			HTTP:    &contract.HTTPBinding{Method: "GET", Path: "/v1/orgs/{oid}/orders/{order_id}"},
		},
	}); err != nil {
		t.Fatalf("re-register GetOrder failed: %v", err)
	}
	if !reg.Unregister("acme.order.v1.OrderService", "WatchOrders") {
		t.Fatal("expected Unregister(WatchOrders) to return true")
	}
	if !reg.Unregister("acme.order.v1.OrderService", "GetSpecialOrder") || !reg.Unregister("acme.order.v1.OrderService", "GetOrder") {
		t.Fatal("expected remaining ops to unregister cleanly")
	}
	if len(reg.Operations()) != 0 {
		t.Fatalf("expected empty registry, got %d ops", len(reg.Operations()))
	}
}
