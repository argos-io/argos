package contract_test

import (
	"errors"
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestRegistryRegisterReturnsClassifiableSentinels(t *testing.T) {
	t.Parallel()

	op := func(name, method, path string) *contract.OperationSpec {
		o := &contract.Operation{Service: "acme.v1.Svc", Name: name, Pattern: contract.PatternUnary}
		if path != "" {
			o.HTTP = &contract.HTTPBinding{Method: method, Path: path}
		}
		return &contract.OperationSpec{Operation: o}
	}

	reg := contract.NewRegistry()
	if err := reg.Register(nil); !errors.Is(err, contract.ErrInvalidSpec) {
		t.Fatalf("nil spec: want ErrInvalidSpec, got %v", err)
	}
	if err := reg.Register(op("", "", "")); !errors.Is(err, contract.ErrInvalidSpec) {
		t.Fatalf("empty name: want ErrInvalidSpec, got %v", err)
	}
	if err := reg.Register(op("Get", "GET", "/v1/items/{id}")); err != nil {
		t.Fatalf("Register Get: %v", err)
	}
	if err := reg.Register(op("Get", "GET", "/v1/other")); !errors.Is(err, contract.ErrDuplicateOperation) {
		t.Fatalf("duplicate op: want ErrDuplicateOperation, got %v", err)
	}
	// Same method + template shape (differing only in parameter name) is ambiguous.
	if err := reg.Register(op("Fetch", "get", "/v1/items/{item_id}")); !errors.Is(err, contract.ErrDuplicateRoute) {
		t.Fatalf("duplicate route: want ErrDuplicateRoute, got %v", err)
	}
	// Failed registration must leave the registry unchanged.
	if _, ok := reg.LookupOperation("acme.v1.Svc", "Fetch"); ok {
		t.Fatal("operation with conflicting route must not be registered")
	}
	// Different method or literal segment is fine.
	if err := reg.Register(op("Delete", "DELETE", "/v1/items/{id}")); err != nil {
		t.Fatalf("Register Delete: %v", err)
	}
	if err := reg.Register(op("Special", "GET", "/v1/items/special")); err != nil {
		t.Fatalf("Register Special: %v", err)
	}
}
