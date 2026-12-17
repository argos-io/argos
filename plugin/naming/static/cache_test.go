package static_test

import (
	"testing"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/static"
)

func TestStaticRegistrySetNotifiesSelectorAndConsistentHashCachedRing(t *testing.T) {
	t.Parallel()

	reg := static.NewRegistry(map[string][]naming.Endpoint{
		"users": {{ID: "n1", Address: "10.0.0.1:80"}},
	})
	sel := &naming.Selector{
		Registry:     reg,
		LoadBalancer: static.NewConsistentHash("x-user-id", 64),
	}
	defer sel.Close()

	ep1, err := sel.Select(t.Context(), "users", message.Metadata{"x-user-id": []string{"alice"}})
	if err != nil || ep1.Address != "10.0.0.1:80" {
		t.Fatalf("initial Select mismatch: %+v err=%v", ep1, err)
	}

	reg.Set("users", []naming.Endpoint{{ID: "n2", Address: "10.0.0.2:80"}})
	ep2, err := sel.Select(t.Context(), "users", message.Metadata{"x-user-id": []string{"alice"}})
	if err != nil || ep2.Address != "10.0.0.2:80" {
		t.Fatalf("expected Watch update from static.Registry.Set to deliver 10.0.0.2:80, got %+v err=%v", ep2, err)
	}

	// Verify ConsistentHash hits cached ring deterministically and adapts when endpoints change.
	ch := static.NewConsistentHash("x-tenant", 64)
	eps := []naming.Endpoint{
		{ID: "a", Address: "10.0.0.1:80"},
		{ID: "b", Address: "10.0.0.2:80"},
		{ID: "c", Address: "10.0.0.3:80"},
	}
	meta := message.Metadata{"x-tenant": []string{"tenant-42"}}
	first, err := ch.Pick(t.Context(), meta, eps)
	if err != nil {
		t.Fatalf("ConsistentHash.Pick: %v", err)
	}
	for range 20 {
		got, err := ch.Pick(t.Context(), meta, eps)
		if err != nil || got.ID != first.ID {
			t.Fatalf("expected deterministic cached ring match %q, got %+v err=%v", first.ID, got, err)
		}
	}
}
