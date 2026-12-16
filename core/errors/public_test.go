package errors_test

import (
	stderrors "errors"
	"testing"

	"github.com/argos-io/argos/core/errors"
)

func TestSanitizeHidesOpaqueMessagesAndDebug(t *testing.T) {
	t.Parallel()

	internal := errors.Wrap(errors.CodeInternal, "db: SELECT * FROM users failed at /srv/app.go:42", stderrors.New("conn refused")).
		WithDomain(errors.DomainBusiness).
		WithRetryable(true).
		WithRemediation("restart pg").
		WithDetails(errors.Detail{Type: "t", Value: []byte("v"), Debug: map[string]any{"stack": "..."}})
	got := errors.Sanitize(internal)
	if got.Message != "internal error" || got.Remediation != "" || got.Cause != nil {
		t.Fatalf("opaque error leaked internals: %+v", got)
	}
	if got.Code != errors.CodeInternal || got.Domain != errors.DomainBusiness || !got.Retryable {
		t.Fatalf("code/domain/retryable must be preserved: %+v", got)
	}
	if len(got.Details) != 1 || got.Details[0].Debug != nil || string(got.Details[0].Value) != "v" {
		t.Fatalf("details must keep typed values and drop Debug: %+v", got.Details)
	}
	if internal.Message == got.Message || internal.Details[0].Debug == nil {
		t.Fatalf("Sanitize must not mutate its input")
	}

	plain := errors.Sanitize(stderrors.New("open /etc/secret: permission denied"))
	if plain.Code != errors.CodeUnknown || plain.Message != "unknown error" {
		t.Fatalf("foreign errors must become a generic UNKNOWN, got %+v", plain)
	}

	notFound := errors.New(errors.CodeNotFound, "order 42 not found").WithRemediation("check id")
	if got := errors.Sanitize(notFound); got.Message != "order 42 not found" || got.Remediation != "check id" {
		t.Fatalf("non-opaque codes keep their author-written message, got %+v", got)
	}
	if errors.Sanitize(nil) != nil {
		t.Fatalf("Sanitize(nil) must be nil")
	}
}
