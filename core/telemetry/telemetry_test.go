package telemetry_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/argos-io/argos/core/telemetry"
)

func TestWrapSlogHandlerInjectsTraceAndSpanID(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	base := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := slog.New(telemetry.WrapSlogHandler(base))

	ctx := telemetry.WithSpanContext(t.Context(), telemetry.SpanContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "0123456789abcdef",
	})
	logger.InfoContext(ctx, "hello telemetry")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse slog JSON output: %v", err)
	}
	if entry["trace_id"] != "0123456789abcdef0123456789abcdef" || entry["span_id"] != "0123456789abcdef" {
		t.Fatalf("expected trace_id and span_id injected, got %+v", entry)
	}
}
