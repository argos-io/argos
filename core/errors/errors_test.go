package errors_test

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
)

func TestCodesRoundTrip(t *testing.T) {
	t.Parallel()

	codes := []errors.Code{
		errors.CodeOK,
		errors.CodeCanceled,
		errors.CodeUnknown,
		errors.CodeInvalidArgument,
		errors.CodeDeadlineExceeded,
		errors.CodeNotFound,
		errors.CodeAlreadyExists,
		errors.CodePermissionDenied,
		errors.CodeResourceExhausted,
		errors.CodeFailedPrecondition,
		errors.CodeAborted,
		errors.CodeOutOfRange,
		errors.CodeUnimplemented,
		errors.CodeInternal,
		errors.CodeUnavailable,
		errors.CodeDataLoss,
		errors.CodeUnauthenticated,
	}

	for _, c := range codes {
		parsed, ok := errors.ParseCode(c.String())
		if !ok || parsed != c {
			t.Fatalf("ParseCode(%q) = (%v, %v), want (%v, true)", c.String(), parsed, ok, c)
		}
	}
	if c, ok := errors.ParseCode("CANCELLED"); !ok || c != errors.CodeCanceled {
		t.Fatalf("ParseCode(CANCELLED) = (%v, %v), want CodeCanceled", c, ok)
	}
}

func TestFromContextAndImmutability(t *testing.T) {
	t.Parallel()

	if errors.CodeOf(context.Canceled) != errors.CodeCanceled {
		t.Fatalf("expected CodeCanceled")
	}
	if errors.CodeOf(context.DeadlineExceeded) != errors.CodeDeadlineExceeded {
		t.Fatalf("expected CodeDeadlineExceeded")
	}

	base := errors.New(errors.CodeUnavailable, "upstream busy").
		WithDomain(errors.DomainProtocol).
		WithRetryable(true).
		WithRetryAfter(250 * time.Millisecond).
		WithRemediation("Retry with exponential backoff").
		WithDetails(errors.Detail{
			Type:  "google.rpc.RetryInfo",
			Value: []byte{0x01, 0x02},
			Debug: map[string]any{"attempt": 1},
		})

	derived := base.WithRetryable(false).WithRemediation("Contact support")
	if !errors.IsRetryable(base) {
		t.Fatalf("mutating derived error should not mutate base")
	}
	if errors.IsRetryable(derived) {
		t.Fatalf("derived should have Retryable=false")
	}
	if !stderrors.Is(derived, errors.New(errors.CodeUnavailable, "")) {
		t.Fatalf("errors.Is should match CodeUnavailable")
	}
	if stderrors.Is(derived, errors.New(errors.CodeUnavailable, "").WithDomain(errors.DomainBusiness)) {
		t.Fatalf("errors.Is should not match mismatched explicit Domain")
	}
}
