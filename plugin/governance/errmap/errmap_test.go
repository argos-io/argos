package errmap_test

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"strings"
	"testing"

	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/plugin/governance/errmap"
)

var (
	errOrderNotFound = stderrors.New("order not found")
	errConflictState = stderrors.New("order already canceled")
)

type domainValidationErr struct {
	Field  string
	Reason string
}

func (e domainValidationErr) Error() string {
	return fmt.Sprintf("%s: %s", e.Field, e.Reason)
}

func TestMapperIsAsPassthroughFallbackAndFilter(t *testing.T) {
	t.Parallel()

	m := errmap.New(
		errmap.Is(errOrderNotFound, argoserr.CodeNotFound,
			errmap.WithRemediation("Verify the order_id exists before querying."),
		),
		errmap.Is(errConflictState, argoserr.CodeFailedPrecondition,
			errmap.WithMessage("order has already been canceled"),
		),
		errmap.As(func(ve domainValidationErr) *argoserr.Error {
			return argoserr.Newf(argoserr.CodeInvalidArgument, "invalid field %s: %s", ve.Field, ve.Reason).
				WithRemediation("Fix input validation constraints.")
		}),
	).WithFallback(argoserr.CodeInternal, "internal service error")

	// 1. Sentinel errors.Is rule (wrapped)
	mapped := m.Map(fmt.Errorf("repo lookup: %w", errOrderNotFound))
	ae := argoserr.From(mapped)
	if ae.Code != argoserr.CodeNotFound || ae.Domain != argoserr.DomainBusiness || ae.Remediation == "" {
		t.Fatalf("unexpected Is mapping: %+v", ae)
	}
	// Without WithMessage the external message is a generic per-code text; the raw
	// error text ("repo lookup: ...") is only reachable internally via Cause.
	if ae.Message != "not found" || strings.Contains(ae.Message, "repo lookup") {
		t.Fatalf("Is mapping leaked internal error text: %q", ae.Message)
	}
	if !stderrors.Is(mapped, errOrderNotFound) || ae.Cause == nil {
		t.Fatalf("original error must be preserved as Cause: %+v", ae)
	}
	if got := errmap.GenericMessage(argoserr.CodeAlreadyExists); got != "already exists" {
		t.Fatalf("unexpected generic message: %q", got)
	}

	// 2. Typed errors.As rule
	typedMapped := m.Map(domainValidationErr{Field: "item", Reason: "must not be empty"})
	aeTyped := argoserr.From(typedMapped)
	if aeTyped.Code != argoserr.CodeInvalidArgument || aeTyped.Domain != argoserr.DomainBusiness || !strings.Contains(aeTyped.Message, "invalid field item") {
		t.Fatalf("unexpected As mapping: %+v", aeTyped)
	}

	// 3. Existing *errors.Error passes through unchanged
	pre := argoserr.New(argoserr.CodeResourceExhausted, "rate limited").WithRetryable(true)
	if got := m.Map(pre); got != pre {
		t.Fatalf("expected existing *errors.Error preserved, got %+v", got)
	}

	// 4. Fallback redacts unknown raw errors
	unknown := stderrors.New("pq: password authentication failed for host 10.0.0.5")
	fb := m.Map(unknown)
	aeFB := argoserr.From(fb)
	if aeFB.Code != argoserr.CodeInternal || strings.Contains(fb.Error(), "10.0.0.5") || aeFB.Message != "internal service error" {
		t.Fatalf("fallback leaked raw error details: %q", fb.Error())
	}

	// 5. Unary and Stream interceptor execution + FilterProvider metadata
	ic := m.Interceptor()
	_, uErr := ic.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return nil, errConflictState
	})(t.Context(), &message.Envelope{})
	if argoserr.CodeOf(uErr) != argoserr.CodeFailedPrecondition || argoserr.From(uErr).Message != "order has already been canceled" {
		t.Fatalf("expected CodeFailedPrecondition on Unary, got %v", uErr)
	}

	sErr := ic.WrapStream(func(context.Context, pipeline.Stream) error {
		return errOrderNotFound
	})(t.Context(), nil)
	if argoserr.CodeOf(sErr) != argoserr.CodeNotFound {
		t.Fatalf("expected CodeNotFound on Stream, got %v", sErr)
	}

	specs := m.Filters()
	if len(specs) != 1 || specs[0].Name != "errmap" || specs[0].Plugin != "governance/errmap" {
		t.Fatalf("unexpected FilterProvider specs: %+v", specs)
	}
}

func TestMapperPreservesEOFAndContextErrorsUnlessExplicitlyMapped(t *testing.T) {
	t.Parallel()

	m := errmap.New(
		errmap.Is(errOrderNotFound, argoserr.CodeNotFound),
	).WithFallback(argoserr.CodeInternal, "internal service error")

	// 1. Clean stream io.EOF is preserved untouched despite WithFallback.
	if got := m.Map(io.EOF); got != io.EOF {
		t.Fatalf("expected io.EOF preserved, got %v", got)
	}
	if sErr := m.Interceptor().WrapStream(func(context.Context, pipeline.Stream) error {
		return io.EOF
	})(t.Context(), nil); sErr != io.EOF {
		t.Fatalf("expected stream io.EOF preserved, got %v", sErr)
	}

	// 2. Unmatched context.Canceled and context.DeadlineExceeded map via errors.From rather than CodeInternal fallback.
	cErr := m.Map(fmt.Errorf("db query: %w", context.Canceled))
	if argoserr.CodeOf(cErr) != argoserr.CodeCanceled {
		t.Fatalf("expected CodeCanceled, got %v", cErr)
	}
	dErr := m.Map(fmt.Errorf("rpc wait: %w", context.DeadlineExceeded))
	if argoserr.CodeOf(dErr) != argoserr.CodeDeadlineExceeded {
		t.Fatalf("expected CodeDeadlineExceeded, got %v", dErr)
	}

	// 3. Explicit domain rules still take precedence when registered.
	explicit := errmap.New(
		errmap.Is(context.DeadlineExceeded, argoserr.CodeUnavailable, errmap.WithMessage("upstream timed out")),
	).WithFallback(argoserr.CodeInternal, "internal")
	if got := explicit.Map(context.DeadlineExceeded); argoserr.CodeOf(got) != argoserr.CodeUnavailable {
		t.Fatalf("expected explicit rule to win over default context mapping, got %v", got)
	}
}
