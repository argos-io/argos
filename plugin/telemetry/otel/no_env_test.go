package otelplugin_test

import (
	"testing"

	"github.com/argos-io/argos/core/telemetry"
	otelplugin "github.com/argos-io/argos/plugin/telemetry/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestNewProviderIgnoresOTELEnvironmentVariables(t *testing.T) {
	// Deliberately NOT t.Parallel() because t.Setenv mutates process env.
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")
	t.Setenv("OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT", "1")

	exp := tracetest.NewInMemoryExporter()
	prov := otelplugin.NewProvider(otelplugin.Options{
		ServiceName:  "no-env-svc",
		SpanExporter: exp,
	})
	defer func() { _ = prov.Shutdown(t.Context()) }()

	_, span := prov.Tracer().Start(t.Context(), "op", telemetry.SpanKindInternal,
		telemetry.Attr{Key: "a", Value: "1"},
		telemetry.Attr{Key: "b", Value: "2"},
	)
	span.End(nil)

	if err := prov.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected span recorded despite OTEL_TRACES_SAMPLER=always_off, got %d spans", len(spans))
	}
	if len(spans[0].Attributes) < 2 {
		t.Fatalf("expected both attributes recorded despite OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT=1, got %d", len(spans[0].Attributes))
	}
}
