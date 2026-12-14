package plugin_test

import (
	"context"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
)

func dummyDesc(kind plugin.Kind, name string, deps ...plugin.Ref) *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:       plugin.Ref{Kind: kind, Name: name},
		DependsOn: deps,
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return struct{}{}, nil
		},
	}
}

func TestTopoSortHappyMissingAndCycles(t *testing.T) {
	t.Parallel()

	refCfg := plugin.Ref{Kind: plugin.KindConfigSource, Name: "yaml"}
	refTel := plugin.Ref{Kind: plugin.KindTelemetry, Name: "otel"}
	refHTTP := plugin.Ref{Kind: plugin.KindTransport, Name: "http"}

	sorted, err := plugin.TopoSort([]*plugin.Descriptor{
		dummyDesc(plugin.KindTransport, "http", refTel, refCfg),
		dummyDesc(plugin.KindTelemetry, "otel", refCfg),
		dummyDesc(plugin.KindConfigSource, "yaml"),
	})
	if err != nil {
		t.Fatalf("TopoSort happy path failed: %v", err)
	}
	if len(sorted) != 3 || sorted[0].Ref != refCfg || sorted[1].Ref != refTel || sorted[2].Ref != refHTTP {
		t.Fatalf("unexpected topological order: %+v", sorted)
	}

	// Missing dependency.
	_, err = plugin.TopoSort([]*plugin.Descriptor{
		dummyDesc(plugin.KindTransport, "http", refTel),
	})
	if errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound for missing dep, got %v", err)
	}

	// Cycle detection.
	refA := plugin.Ref{Kind: plugin.KindCodec, Name: "a"}
	refB := plugin.Ref{Kind: plugin.KindCodec, Name: "b"}
	_, err = plugin.TopoSort([]*plugin.Descriptor{
		dummyDesc(plugin.KindCodec, "a", refB),
		dummyDesc(plugin.KindCodec, "b", refA),
	})
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition for cycle, got %v", err)
	}
	if !strings.Contains(err.Error(), "->") {
		t.Fatalf("expected cycle path in error message, got %q", err.Error())
	}
}
