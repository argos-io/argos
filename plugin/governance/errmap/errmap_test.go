package errmap_test

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"testing"

	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/plugin/governance/errmap"
)

var (
	errOrderNotFound   = stderrors.New("order not found")
	errConflictState   = stderrors.New("order already canceled")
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
	if argoserr.CodeOf(uErr) != argoserr.CodeFailedPrecondition {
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
