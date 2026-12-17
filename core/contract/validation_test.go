package contract_test

import (
	"encoding/json"
	stderrors "errors"
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestParamSourceJSONAndRegistryValidation(t *testing.T) {
	t.Parallel()

	// ParamSource marshals as string and unmarshals both strings and legacy numbers.
	b := contract.ParamBinding{Name: "id", Field: "OrderId", Source: contract.ParamPath}
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatalf("Marshal ParamBinding: %v", err)
	}
	var decoded contract.ParamBinding
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.Source != contract.ParamPath {
		t.Fatalf("Unmarshal string ParamSource: %+v err=%v", decoded, err)
	}
	var legacy contract.ParamBinding
	if err := json.Unmarshal([]byte(`{"name":"q","field":"Query","source":2}`), &legacy); err != nil || legacy.Source != contract.ParamQuery {
		t.Fatalf("Unmarshal numeric ParamSource: %+v err=%v", legacy, err)
	}
	if err := json.Unmarshal([]byte(`{"source":"unknown_src"}`), &legacy); err == nil {
		t.Fatalf("expected error on unknown ParamSource string")
	}

	reg := contract.NewRegistry()
	badOps := []*contract.Operation{
		{Service: "/", Name: "Ping"},
		{Service: "   ", Name: "Ping"},
		{Service: "svc/sub", Name: "Ping"},
		{Service: "svc", Name: "/"},
		{Service: "svc", Name: "tools//list"},
		{Service: "svc", Name: "bad method"},
		{Service: "svc", Name: "EmptyBrace", HTTP: &contract.HTTPBinding{Method: "GET", Path: "/v1/{}"}},
		{Service: "svc", Name: "SpaceBrace", HTTP: &contract.HTTPBinding{Method: "GET", Path: "/v1/{ }"}},
		{Service: "svc", Name: "Unbalanced", HTTP: &contract.HTTPBinding{Method: "GET", Path: "/v1/{id"}},
		{Service: "svc", Name: "InlineBrace", HTTP: &contract.HTTPBinding{Method: "GET", Path: "/v1/pre{id}"}},
		{Service: "svc", Name: "DupParam", HTTP: &contract.HTTPBinding{Method: "GET", Path: "/v1/{id}/items/{id}"}},
	}
	for i, op := range badOps {
		if err := reg.Register(&contract.OperationSpec{Operation: op}); !stderrors.Is(err, contract.ErrInvalidSpec) {
			t.Errorf("case %d (%+v): expected ErrInvalidSpec, got %v", i, op, err)
		}
	}
	// Hierarchical JSON-RPC / MCP method names (e.g. "_mcp" + "tools/list") are valid.
	if err := reg.Register(&contract.OperationSpec{Operation: &contract.Operation{Service: "_mcp", Name: "tools/list"}}); err != nil {
		t.Fatalf("expected hierarchical MCP method tools/list to register, got %v", err)
	}

	// Operation.Clone deep-copies nested pointers and slices.
	exposed := true
	orig := &contract.Operation{
		Service:         "svc",
		Name:            "Get",
		Examples:        []string{"ex1"},
		SensitiveFields: []string{"secret"},
		HTTP:            &contract.HTTPBinding{Method: "GET", Path: "/v1/{id}", Params: []contract.ParamBinding{b}},
		Tool:            contract.ToolAnnotations{Exposed: &exposed},
	}
	cp := orig.Clone()
	cp.Examples[0] = "changed"
	cp.HTTP.Path = "/v2/{id}"
	*cp.Tool.Exposed = false
	if orig.Examples[0] != "ex1" || orig.HTTP.Path != "/v1/{id}" || !*orig.Tool.Exposed {
		t.Fatalf("Operation.Clone shared mutable state")
	}
}
