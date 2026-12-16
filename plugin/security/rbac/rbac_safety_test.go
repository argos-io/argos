package rbac_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/rbac"
)

func TestRBACEmptyRulesWarnsOnceAndAllowsNonAgent(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	authz := rbac.NewAuthorizer(rbac.WithLogger(logger))
	if !strings.Contains(buf.String(), "empty rule set") {
		t.Fatalf("expected warning on empty rule set, got %q", buf.String())
	}

	// Human caller passes under empty rule set.
	if err := authz.Authorize(t.Context(), &security.Identity{
		Subject: "alice",
		Type:    security.PrincipalHuman,
	}, security.Action{Service: "svc", Method: "Op"}); err != nil {
		t.Fatalf("human should be permitted under empty rules, got %v", err)
	}

	// Non-empty rule set does NOT warn.
	buf.Reset()
	_ = rbac.NewAuthorizer(
		rbac.WithLogger(logger),
		rbac.WithRules(rbac.Rule{Name: "allow-all"}),
	)
	if buf.Len() != 0 {
		t.Fatalf("unexpected warning when rules are configured: %q", buf.String())
	}
}

func TestRBACAgentTreatsUnknownSideEffectAsPotentiallyDestructive(t *testing.T) {
	t.Parallel()

	authz := rbac.NewAuthorizer(rbac.WithRules(rbac.Rule{
		Name:       "allow-agent",
		Principals: []security.PrincipalType{security.PrincipalAgent},
	}))
	itc := rbac.ServerInterceptor(authz)
	h := itc.WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{Body: "ok"}, nil
	})

	callWithOp := func(op *contract.Operation) error {
		ctx := pipeline.WithCallInfo(
			security.WithIdentity(t.Context(), &security.Identity{
				Subject: "agent-1",
				Type:    security.PrincipalAgent,
			}),
			pipeline.CallInfo{Service: "svc.v1.S", Method: "Op", Operation: op},
		)
		_, err := h(ctx, &message.Envelope{})
		return err
	}

	// Unspecified side_effect and not idempotent -> denied without approval hook.
	if err := callWithOp(&contract.Operation{Service: "svc.v1.S", Name: "Op"}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("unspecified non-idempotent op must require approval for agent, got %v", err)
	}
	// Explicitly idempotent (even with empty side_effect) -> allowed.
	if err := callWithOp(&contract.Operation{Service: "svc.v1.S", Name: "Op", Idempotent: true}); err != nil {
		t.Fatalf("explicitly idempotent op should execute without approval, got %v", err)
	}
	// Explicitly read_only -> allowed.
	if err := callWithOp(&contract.Operation{Service: "svc.v1.S", Name: "Op", SideEffect: contract.SideEffectReadOnly}); err != nil {
		t.Fatalf("explicitly read_only op should execute without approval, got %v", err)
	}
	// Explicitly destructive (even if idempotent) -> still requires approval.
	if err := callWithOp(&contract.Operation{Service: "svc.v1.S", Name: "Op", SideEffect: contract.SideEffectDestructive, Idempotent: true}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("destructive op must always require approval for agent, got %v", err)
	}
}
