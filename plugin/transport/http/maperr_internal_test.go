package httptransport

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/argos-io/argos/core/errors"
)

// TestMapClientErr verifies ctx errors (as wrapped by net/http) map to
// non-retryable CANCELED / DEADLINE_EXCEEDED and other failures to retryable
// UNAVAILABLE.
func TestMapClientErr(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err       error
		code      errors.Code
		retryable bool
	}{
		{&url.Error{Op: "Get", URL: "http://x", Err: context.Canceled}, errors.CodeCanceled, false},
		{&url.Error{Op: "Get", URL: "http://x", Err: context.DeadlineExceeded}, errors.CodeDeadlineExceeded, false},
		{fmt.Errorf("read: %w", context.DeadlineExceeded), errors.CodeDeadlineExceeded, false},
		{&url.Error{Op: "Post", URL: "http://x", Err: stderrors.New("connection refused")}, errors.CodeUnavailable, true},
		{errors.New(errors.CodeCanceled, "stream closed"), errors.CodeCanceled, false},
	}
	for _, tc := range cases {
		ae := errors.From(mapClientErr("op", tc.err))
		if ae.Code != tc.code || ae.Retryable != tc.retryable {
			t.Errorf("mapClientErr(%v) = %v (retryable=%v), want %v (retryable=%v)", tc.err, ae.Code, ae.Retryable, tc.code, tc.retryable)
		}
	}
}
