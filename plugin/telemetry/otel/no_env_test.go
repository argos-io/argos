package otelplugin_test

import (
	"testing"

	"github.com/argos-io/argos/core/telemetry"
	otelplugin "github.com/argos-io/argos/plugin/telemetry/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestNewProviderIgnoresOTELEnvironmentVariables(t *testing.T) {
	// Deliberately NOT t.Parallel() because t.Setenv mutates process env.
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")
	t.Setenv("OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT", "1")
	t.Setenv("OTEL_METRICS_EXEMPLAR_FILTER", "always_off")

	exp := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	prov := otelplugin.NewProvider(otelplugin.Options{
		ServiceName:  "no-env-svc",
		SpanExporter: exp,
		MetricReader: reader,
	})
	defer func() { _ = prov.Shutdown(t.Context()) }()

	ctx, span := prov.Tracer().Start(t.Context(), "op", telemetry.SpanKindInternal,
		telemetry.Attr{Key: "a", Value: "1"},
		telemetry.Attr{Key: "b", Value: "2"},
	)
	prov.Meter().Counter("test.counter", 1, telemetry.Attr{Key: "k", Value: "v"})
	_ = ctx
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
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rm.ScopeMetrics) == 0 {
		t.Fatalf("expected metrics collected with explicit exemplar filter")
	}
}

