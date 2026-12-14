package recovery_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/plugin/std/governance/recovery"
)

func TestRecoveryInterceptorUnaryAndStream(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	rec := recovery.New(logger)

	h := rec.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		panic("boom unary")
	})
	_, err := h(t.Context(), &message.Envelope{Service: "s", Method: "m"})
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal, got %v", err)
	}
	if !strings.Contains(logBuf.String(), "boom unary") {
		t.Fatalf("expected panic message logged")
	}

	sh := rec.WrapStream(func(context.Context, pipeline.Stream) error {
		panic("boom stream")
	})
	if err := sh(t.Context(), nil); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal on stream panic, got %v", err)
	}
}
