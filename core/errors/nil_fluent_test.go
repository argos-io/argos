package errors_test

import (
	"io"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
)

func TestNilErrorFluentMethodsReturnNilWithoutPanic(t *testing.T) {
	t.Parallel()

	var e *errors.Error
	if e.WithDomain(errors.DomainProtocol) != nil {
		t.Fatal("WithDomain on nil must return nil")
	}
	if e.WithRetryable(true) != nil {
		t.Fatal("WithRetryable on nil must return nil")
	}
	if e.WithRetryAfter(time.Second) != nil {
		t.Fatal("WithRetryAfter on nil must return nil")
	}
	if e.WithRemediation("retry") != nil {
		t.Fatal("WithRemediation on nil must return nil")
	}
	if e.WithDetails(errors.Detail{Type: "test"}) != nil {
		t.Fatal("WithDetails on nil must return nil")
	}
	if e.WithCause(io.EOF) != nil {
		t.Fatal("WithCause on nil must return nil")
	}
}
