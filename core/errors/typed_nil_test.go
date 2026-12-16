package errors_test

import (
	"testing"

	"github.com/argos-io/argos/core/errors"
)

func TestTypedNilErrorDoesNotPanic(t *testing.T) {
	t.Parallel()
	var typedNil *errors.Error
	var err error = typedNil
	if got := errors.CodeOf(err); got != errors.CodeUnknown {
		t.Fatalf("CodeOf(typed nil) = %v, want Unknown", got)
	}
	if errors.IsRetryable(err) {
		t.Fatal("IsRetryable(typed nil) = true, want false")
	}
	if errors.From(err) == nil {
		t.Fatal("From(typed nil) returned nil for a non-nil error interface")
	}
}
