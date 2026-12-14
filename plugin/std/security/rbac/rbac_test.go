package rbac_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/std/security/rbac"
)

func TestRBACPoliciesAndAgentDestructiveApproval(t *testing.T) {
	t.Parallel()

	authz := rbac.NewAuthorizer(rbac.WithRules(
		rbac.Rule{
			Name:           "readers",
			Principals:     []security.PrincipalType{security.PrincipalHuman, security.PrincipalAgent},
			RequiredScopes: []string{"orders:read"},
			Services:       []string{"order.v1.OrderService"},
			Methods:        []string{"GetOrder", "DeleteOrder"},
		},
		rbac.Rule{
			Name:        "deny-anonymous-writes",
			Principals:  []security.PrincipalType{security.PrincipalAnonymous},
			SideEffects: []contract.SideEffect{contract.SideEffectDestructive},
			Deny:        true,
		},
	))

	itc := rbac.ServerInterceptor(authz)
	unaryH := itc.WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{Body: "ok"}, nil
	})

	readCtx := pipeline.WithCallInfo(
		security.WithIdentity(t.Context(), &security.Identity{
			Subject: "agent-1",
			Type:    security.PrincipalAgent,
			Scopes:  []string{"orders:read"},
		}),
		pipeline.CallInfo{
			Service: "order.v1.OrderService",
			Method:  "GetOrder",
			Operation: &contract.Operation{
				Service:    "order.v1.OrderService",
				Name:       "GetOrder",
				SideEffect: contract.SideEffectReadOnly,
			},
		},
	)
	if _, err := unaryH(readCtx, &message.Envelope{}); err != nil {
		t.Fatalf("Agent read_only with matching scope should succeed, got %v", err)
	}

	// Agent attempting destructive call WITHOUT ApprovalHook -> PermissionDenied
	deleteCtx := pipeline.WithCallInfo(
		security.WithIdentity(t.Context(), &security.Identity{
			Subject: "agent-1",
			Type:    security.PrincipalAgent,
			Scopes:  []string{"orders:read"},
		}),
		pipeline.CallInfo{
			Service: "order.v1.OrderService",
			Method:  "DeleteOrder",
			Operation: &contract.Operation{
				Service:    "order.v1.OrderService",
				Name:       "DeleteOrder",
				SideEffect: contract.SideEffectDestructive,
			},
		},
	)
	if _, err := unaryH(deleteCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied for unapproved agent destructive call, got %v", err)
	}

	// Configure ApprovalHook -> invoked and permits when approved
	var approved atomic.Bool
	approved.Store(false)
	authz.SetApprovalHook(func(_ context.Context, id *security.Identity, act security.Action) error {
		if !approved.Load() {
			return errors.New(errors.CodePermissionDenied, "human confirmation required")
		}
		return nil
	})
	if _, err := unaryH(deleteCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected denied before approval toggle, got %v", err)
	}
	approved.Store(true)
	if _, err := unaryH(deleteCtx, &message.Envelope{}); err != nil {
		t.Fatalf("expected approved destructive operation to succeed, got %v", err)
	}

	// Rule hot update denying specific subject
	authz.UpdateRules([]rbac.Rule{
		{Name: "block-agent-1", Subjects: []string{"agent-1"}, Deny: true},
	})
	if _, err := unaryH(readCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected immediate deny after hot rule update, got %v", err)
	}
}
