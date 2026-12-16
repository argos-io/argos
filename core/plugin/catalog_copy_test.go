package plugin_test

import (
	"testing"

	"github.com/argos-io/argos/core/plugin"
)

func TestCatalogReturnsDefensiveCopies(t *testing.T) {
	t.Parallel()

	dep := plugin.Ref{Kind: plugin.KindTelemetry, Name: "otel"}
	src := dummyDesc(plugin.KindTransport, "http", dep)
	src.ConfigSchema = []byte(`{"type":"object"}`)

	cat := plugin.NewCatalog()
	if err := cat.Register(src); err != nil {
		t.Fatalf("Register: %v", err)
	}
	// Mutating the caller's descriptor after Register must not leak into the Catalog.
	src.DependsOn[0] = plugin.Ref{Kind: "x", Name: "mutated"}
	src.Version = "mutated"

	got, ok := cat.Get(src.Ref)
	if !ok {
		t.Fatal("Get: not found")
	}
	if got.DependsOn[0] != dep || got.Version != "" {
		t.Fatalf("Register did not copy descriptor: %+v", got)
	}

	// Mutating a returned descriptor must not affect the Catalog either.
	got.DependsOn[0] = plugin.Ref{Kind: "y", Name: "mutated"}
	got.ConfigSchema[0] = 'X'
	got.Description = "mutated"
	for _, d := range cat.List() {
		d.DependsOn[0] = plugin.Ref{Kind: "z", Name: "mutated"}
	}

	again, _ := cat.Get(src.Ref)
	if again.DependsOn[0] != dep || string(again.ConfigSchema) != `{"type":"object"}` || again.Description != "" {
		t.Fatalf("Catalog state mutated through returned descriptor: %+v", again)
	}
	if again.New == nil {
		t.Fatal("factory must be preserved in copies")
	}
}
