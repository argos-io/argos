package telemetry_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"testing/slogtest"

	"github.com/argos-io/argos/core/telemetry"
)

func TestWrapSlogHandlerPassesSlogtestAndKeepsTraceAtRootUnderWithGroup(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	err := slogtest.TestHandler(
		telemetry.WrapSlogHandler(slog.NewJSONHandler(&buf, nil)),
		func() []map[string]any {
			var results []map[string]any
			for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
				if len(line) == 0 {
					continue
				}
				var m map[string]any
				if err := json.Unmarshal(line, &m); err != nil {
					t.Fatalf("unmarshal log line %q: %v", line, err)
				}
				results = append(results, m)
			}
			return results
		},
	)
	if err != nil {
		t.Fatalf("slogtest.TestHandler failed: %v", err)
	}

	var groupedBuf bytes.Buffer
	base := telemetry.WrapSlogHandler(slog.NewJSONHandler(&groupedBuf, nil))
	logger := slog.New(base).
		With("app", "orders").
		WithGroup("").
		WithGroup("http").
		With("method", "POST")

	ctx := telemetry.WithSpanContext(t.Context(), telemetry.SpanContext{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:  "00f067aa0ba902b7",
	})
	logger.InfoContext(ctx, "handled", "status", 200)

	var entry map[string]any
	if err := json.Unmarshal(groupedBuf.Bytes(), &entry); err != nil {
		t.Fatalf("Unmarshal grouped JSON log: %v", err)
	}
	if entry["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || entry["span_id"] != "00f067aa0ba902b7" {
		t.Fatalf("expected trace_id and span_id at root level, got %+v", entry)
	}
	if entry["app"] != "orders" {
		t.Fatalf("expected root attr app=orders, got %+v", entry)
	}
	httpGroup, ok := entry["http"].(map[string]any)
	if !ok || httpGroup["method"] != "POST" || httpGroup["status"] != float64(200) {
		t.Fatalf("expected grouped attrs under http, got %+v", entry["http"])
	}
	if _, leaked := httpGroup["trace_id"]; leaked {
		t.Fatalf("trace_id must not be nested inside group: %+v", httpGroup)
	}
}
