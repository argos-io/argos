package errors_test

import (
	stderrors "errors"
	"testing"

	"github.com/argos-io/argos/core/errors"
)

func TestTypedNilErrorIsAndZeroCodeNormalization(t *testing.T) {
	t.Parallel()

	var typedNil *errors.Error
	errVal := errors.New(errors.CodeNotFound, "missing")
	if stderrors.Is(errVal, typedNil) {
		t.Fatal("errors.Is(non-nil, typed-nil) must be false")
	}
	if !stderrors.Is(typedNil, typedNil) {
		// stdlib errors.Is checks == first before calling Is; verify non-nil against typed-nil and vice versa.
		t.Fatal("errors.Is(typed-nil, typed-nil) must be true")
	}
	if stderrors.Is(typedNil, errVal) {
		t.Fatal("errors.Is(typed-nil, non-nil) must be false")
	}

	zeroCode := &errors.Error{Code: errors.CodeOK, Message: "secret internal detail"}
	norm := errors.From(zeroCode)
	if norm.Code != errors.CodeUnknown {
		t.Fatalf("From(CodeOK).Code = %v, want CodeUnknown", norm.Code)
	}
	if zeroCode.Code != errors.CodeOK {
		t.Fatal("From() must clone before normalizing CodeOK")
	}

	outOfRange := &errors.Error{Code: errors.Code(250), Message: "weird code"}
	if got := errors.From(outOfRange).Code; got != errors.CodeUnknown {
		t.Fatalf("From(out-of-range).Code = %v, want CodeUnknown", got)
	}
	if !errors.IsOpaque(errors.CodeOK) || !errors.IsOpaque(errors.Code(250)) {
		t.Fatal("IsOpaque must treat CodeOK and out-of-range codes as opaque")
	}

	san := errors.Sanitize(zeroCode)
	if san.Code != errors.CodeUnknown {
		t.Fatalf("Sanitize(CodeOK).Code = %v, want CodeUnknown", san.Code)
	}
	if san.Message == "secret internal detail" {
		t.Fatalf("Sanitize(CodeOK) leaked opaque message: %q", san.Message)
	}
}
