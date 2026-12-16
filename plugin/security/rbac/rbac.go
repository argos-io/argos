// Package rbac implements rule-based authorization using security.Identity,
// Canonical IR side_effect annotations, and an explicit Agent destructive ApprovalHook.
package rbac

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
)

// Rule defines an allow or deny policy evaluated against Identity and Action.
type Rule struct {
	Name           string
	Principals     []security.PrincipalType
	Subjects       []string
	RequiredScopes []string
	Services       []string
	Methods        []string
	SideEffects    []contract.SideEffect
	Deny           bool
}

// ApprovalHook verifies authorization when a PrincipalAgent invokes a destructive
// or unspecified non-idempotent operation.
type ApprovalHook func(ctx context.Context, id *security.Identity, action security.Action) error

// Option configures an RBAC Authorizer.
type Option func(*Authorizer)

// WithRules populates initial policy rules.
func WithRules(rules ...Rule) Option {
	return func(a *Authorizer) {
		a.UpdateRules(rules)
	}
}

// WithAgentApprovalHook sets the callback governing PrincipalAgent destructive operations.
func WithAgentApprovalHook(hook ApprovalHook) Option {
	return func(a *Authorizer) {
		a.SetApprovalHook(hook)
	}
}

// WithLogger injects the slog.Logger used for operational warnings (e.g. empty rule set).
func WithLogger(logger *slog.Logger) Option {
	return func(a *Authorizer) {
		if logger != nil {
			a.logger = logger
		}
	}
}

// Authorizer enforces RBAC policies across human, service, and agent callers.
type Authorizer struct {
	mu       sync.RWMutex
	rules    []Rule
	approval ApprovalHook
	logger   *slog.Logger
}

var _ security.Authorizer = (*Authorizer)(nil)

// NewAuthorizer builds an RBAC Authorizer.
// An Authorizer constructed with zero rules allows all callers (subject to the
// Agent destructive-operation guard) and logs a single warning at construction time.
func NewAuthorizer(opts ...Option) *Authorizer {
	a := &Authorizer{logger: slog.Default()}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if len(a.rules) == 0 && a.logger != nil {
		a.logger.Warn("argos rbac: started with empty rule set; all authenticated/anonymous principals are permitted by default (Agent destructive guard still applies)")
	}
	return a
}

// UpdateRules atomically replaces policy rules.
func (a *Authorizer) UpdateRules(rules []Rule) {
	cp := make([]Rule, len(rules))
	for i, r := range rules {
		r.Principals = slices.Clone(r.Principals)
		r.Subjects = slices.Clone(r.Subjects)
		r.RequiredScopes = slices.Clone(r.RequiredScopes)
		r.Services = slices.Clone(r.Services)
		r.Methods = slices.Clone(r.Methods)
		r.SideEffects = slices.Clone(r.SideEffects)
		cp[i] = r
	}
	a.mu.Lock()
	a.rules = cp
	a.mu.Unlock()
}

// SetApprovalHook sets or clears the destructive Agent ApprovalHook.
func (a *Authorizer) SetApprovalHook(hook ApprovalHook) {
	a.mu.Lock()
	a.approval = hook
	a.mu.Unlock()
}

func (a *Authorizer) Authorize(ctx context.Context, id *security.Identity, action security.Action) error {
	if id == nil {
		id = &security.Identity{Type: security.PrincipalAnonymous}
	}

	a.mu.RLock()
	rules := a.rules
	approval := a.approval
	a.mu.RUnlock()

	var allowed bool
	for _, rule := range rules {
		if !ruleMatches(rule, id, action) {
			continue
		}
		if rule.Deny {
			return errors.Newf(errors.CodePermissionDenied,
				"principal %q denied on %s/%s by policy %q",
				id.Subject, action.Service, action.Method, rule.Name).
				WithDomain(errors.DomainFramework).
				WithRemediation("Request a higher-privilege credential or policy exception.")
		}
		allowed = true
	}

	if len(rules) > 0 && !allowed {
		return errors.Newf(errors.CodePermissionDenied,
			"principal %q lacks RBAC permission for %s/%s",
			id.Subject, action.Service, action.Method).
			WithDomain(errors.DomainFramework).
			WithRemediation("Ensure caller Identity has matching scopes and role permissions.")
	}

	potentiallyDestructive := action.SideEffect == string(contract.SideEffectDestructive) ||
		(action.SideEffect == "" && !action.Idempotent)
	if id.Type == security.PrincipalAgent && potentiallyDestructive {
		if approval == nil {
			return errors.Newf(errors.CodePermissionDenied,
				"agent principal %q cannot perform potentially destructive operation %s/%s without explicit approval",
				id.Subject, action.Service, action.Method).
				WithDomain(errors.DomainFramework).
				WithRemediation("Declare side_effect (read_only/mutating) or idempotent=true on the operation, obtain human confirmation, or configure an Agent ApprovalHook.")
		}
		if err := approval(ctx, id, action); err != nil {
			ae := errors.From(err)
			if ae.Code == errors.CodeOK || ae.Code == errors.CodeUnknown {
				return errors.Wrap(errors.CodePermissionDenied, "agent destructive approval rejected", err).
					WithDomain(errors.DomainFramework)
			}
			return ae
		}
	}

	return nil
}

// ServerInterceptor enforces authz for Unary and Stream calls using Context Identity + CallInfo.
func ServerInterceptor(authz security.Authorizer) pipeline.Interceptor {
	check := func(ctx context.Context, svc, meth string) error {
		id, _ := security.IdentityFromContext(ctx)
		ci, ok := pipeline.CallInfoFromContext(ctx)
		var se string
		var idempotent bool
		if ok {
			if ci.Service != "" {
				svc = ci.Service
			}
			if ci.Method != "" {
				meth = ci.Method
			}
			if ci.Operation != nil {
				se = string(ci.Operation.SideEffect)
				idempotent = ci.Operation.Idempotent
			}
		}
		return authz.Authorize(ctx, id, security.Action{
			Service:    svc,
			Method:     meth,
			SideEffect: se,
			Idempotent: idempotent,
		})
	}

	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var svc, meth string
				if req != nil {
					svc, meth = req.Service, req.Method
				}
				if err := check(ctx, svc, meth); err != nil {
					return nil, err
				}
				return next(ctx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				if err := check(ctx, "", ""); err != nil {
					return err
				}
				return next(ctx, s)
			}
		},
	}
}

func ruleMatches(r Rule, id *security.Identity, act security.Action) bool {
	if len(r.Principals) > 0 && !slices.Contains(r.Principals, id.Type) {
		return false
	}
	if len(r.Subjects) > 0 && !slices.Contains(r.Subjects, id.Subject) {
		return false
	}
	if len(r.Services) > 0 && !matchWildcard(r.Services, act.Service) {
		return false
	}
	if len(r.Methods) > 0 && !matchWildcard(r.Methods, act.Method) {
		return false
	}
	if len(r.SideEffects) > 0 && !slices.Contains(r.SideEffects, contract.SideEffect(act.SideEffect)) {
		return false
	}
	for _, need := range r.RequiredScopes {
		if !slices.Contains(id.Scopes, need) {
			return false
		}
	}
	return true
}

func matchWildcard(patterns []string, target string) bool {
	for _, p := range patterns {
		if p == "*" || p == target {
			return true
		}
	}
	return false
}
