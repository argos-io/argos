// Package rbac implements rule-based authorization using security.Identity,
// Canonical IR side_effect annotations, and an explicit Agent destructive ApprovalHook.
package rbac

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/telemetry"
)

var rbacConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"allow_empty_rules": {
			"type": "boolean",
			"default": false,
			"x-mutability": "dynamic",
			"description": "Explicit opt-in allowing non-destructive requests when no RBAC rules are configured (default false: fail-closed)."
		},
		"rules": {
			"type": "array",
			"x-mutability": "dynamic",
			"description": "Ordered RBAC allow/deny rules evaluated against caller Identity and Canonical IR Action.",
			"items": {
				"type": "object",
				"additionalProperties": false,
				"properties": {
					"name": {"type": "string"},
					"principals": {"type": "array", "items": {"type": "string"}},
					"subjects": {"type": "array", "items": {"type": "string"}},
					"required_scopes": {"type": "array", "items": {"type": "string"}},
					"services": {"type": "array", "items": {"type": "string"}},
					"methods": {"type": "array", "items": {"type": "string"}},
					"side_effects": {"type": "array", "items": {"type": "string"}},
					"deny": {"type": "boolean"}
				}
			}
		}
	}
}`)

// Descriptor returns the immutable plugin Descriptor for RBAC authorization.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindSecurity, Name: "rbac"},
		Version:      "0.1.0",
		Description:  "Fail-closed RBAC authorizer with Canonical IR side-effect matching and PrincipalAgent destructive approval guard",
		ConfigPrefix: "security.rbac",
		ConfigSchema: rbacConfigSchema,
		New: func(ctx context.Context, cfg config.Decoder, deps plugin.Resolver) (plugin.Instance, error) {
			var opts []Option
			if deps != nil {
				for _, inst := range deps.ResolveByKind(plugin.KindTelemetry) {
					if tp, ok := inst.(telemetry.Provider); ok && tp.Logger() != nil {
						opts = append(opts, WithLogger(tp.Logger()))
						break
					}
				}
			}
			return NewFromConfig(ctx, cfg, opts...)
		},
	}
}

// Rule defines an allow or deny policy evaluated against Identity and Action.
type Rule struct {
	Name           string                   `json:"name" yaml:"name"`
	Principals     []security.PrincipalType `json:"principals,omitempty" yaml:"principals,omitempty"`
	Subjects       []string                 `json:"subjects,omitempty" yaml:"subjects,omitempty"`
	RequiredScopes []string                 `json:"required_scopes,omitempty" yaml:"required_scopes,omitempty"`
	Services       []string                 `json:"services,omitempty" yaml:"services,omitempty"`
	Methods        []string                 `json:"methods,omitempty" yaml:"methods,omitempty"`
	SideEffects    []contract.SideEffect    `json:"side_effects,omitempty" yaml:"side_effects,omitempty"`
	Deny           bool                     `json:"deny,omitempty" yaml:"deny,omitempty"`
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

// WithAllowEmptyRules controls whether an empty rule set permits non-destructive requests
// (still subject to the PrincipalAgent destructive-operation guard).
// By default (false), an empty rule set fails closed with CodePermissionDenied.
func WithAllowEmptyRules(allow bool) Option {
	return func(a *Authorizer) {
		a.mu.Lock()
		a.allowEmpty = allow
		a.mu.Unlock()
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
	mu          sync.RWMutex
	baseOpts    []Option
	rules       []Rule
	allowEmpty  bool
	approval    ApprovalHook
	logger      *slog.Logger
	initialized bool
}

var (
	_ security.Authorizer   = (*Authorizer)(nil)
	_ plugin.Reloader       = (*Authorizer)(nil)
	_ plugin.Inspector      = (*Authorizer)(nil)
	_ plugin.FilterProvider = (*Authorizer)(nil)
	_ plugin.FilterFactory  = (*Authorizer)(nil)
)

// NewAuthorizer builds an RBAC Authorizer.
// By default (allowEmpty == false), an Authorizer with zero rules fails closed with
// CodePermissionDenied unless WithAllowEmptyRules(true) is explicitly configured.
func NewAuthorizer(opts ...Option) *Authorizer {
	a := &Authorizer{logger: slog.Default(), baseOpts: slices.Clone(opts)}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	a.mu.Lock()
	a.initialized = true
	empty := len(a.rules) == 0
	allowEmpty := a.allowEmpty
	lg := a.logger
	a.mu.Unlock()
	if empty {
		warnEmptyRules(lg, allowEmpty, "started")
	}
	return a
}

// NewFromConfig builds an RBAC Authorizer from scoped configuration keys under security.rbac.
func NewFromConfig(ctx context.Context, cfg config.Decoder, opts ...Option) (*Authorizer, error) {
	a := &Authorizer{logger: slog.Default(), baseOpts: slices.Clone(opts)}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if cfg != nil {
		if err := a.Reload(ctx, cfg); err != nil {
			return nil, err
		}
	}
	a.mu.Lock()
	a.initialized = true
	empty := len(a.rules) == 0
	allowEmpty := a.allowEmpty
	lg := a.logger
	a.mu.Unlock()
	if empty {
		warnEmptyRules(lg, allowEmpty, "started")
	}
	return a, nil
}

func warnEmptyRules(lg *slog.Logger, allowEmpty bool, phase string) {
	if lg == nil {
		lg = slog.Default()
	}
	if allowEmpty {
		lg.Warn("argos rbac: " + phase + " with empty rule set and allow_empty_rules=true; non-destructive requests are permitted by default (destructive operations remain denied; Agent destructive guard still applies)")
		return
	}
	lg.Warn("argos rbac: " + phase + " with empty rule set; fail-closed mode active (all requests denied until rules are configured)")
}

func cloneRules(rules []Rule) []Rule {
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
	return cp
}

// UpdateRules atomically replaces policy rules and logs a warning if updated to 0 rules.
func (a *Authorizer) UpdateRules(rules []Rule) {
	cp := cloneRules(rules)
	a.mu.Lock()
	a.rules = cp
	warn := a.initialized && len(cp) == 0
	allowEmpty := a.allowEmpty
	lg := a.logger
	a.mu.Unlock()
	if warn {
		warnEmptyRules(lg, allowEmpty, "updated")
	}
}

// Reload implements plugin.Reloader, rebuilding allow_empty_rules and active RBAC rules
// cleanly from initial programmatic baseOpts plus cfg so deleted rules are revoked immediately.
func (a *Authorizer) Reload(_ context.Context, cfg config.Decoder) error {
	if cfg == nil {
		return nil
	}
	allowVal, hasAllow, err := decodeStrictBool(cfg, "allow_empty_rules")
	if err != nil {
		return err
	}
	_, hasRules := cfg.Get("rules")
	var parsedRules []Rule
	if hasRules {
		var raw struct {
			Rules []Rule `json:"rules"`
		}
		if err := cfg.Decode(&raw); err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "rbac: invalid rules configuration", err).
				WithDomain(errors.DomainFramework)
		}
		parsedRules = cloneRules(raw.Rules)
	}

	a.mu.Lock()
	cand := &Authorizer{logger: slog.Default()}
	for _, opt := range a.baseOpts {
		if opt != nil {
			opt(cand)
		}
	}
	if hasAllow {
		cand.allowEmpty = allowVal
	}
	if hasRules {
		cand.rules = parsedRules
	}
	a.rules = cand.rules
	a.allowEmpty = cand.allowEmpty
	warn := a.initialized && len(a.rules) == 0
	allowEmpty := a.allowEmpty
	lg := a.logger
	a.mu.Unlock()
	if warn {
		warnEmptyRules(lg, allowEmpty, "updated")
	}
	return nil
}

func decodeStrictBool(cfg config.Decoder, key string) (bool, bool, error) {
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return false, false, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, true, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, nil
		case "false":
			return false, true, nil
		}
	}
	return false, false, errors.Newf(errors.CodeInvalidArgument, "rbac: %s must be a boolean", key).
		WithDomain(errors.DomainFramework)
}

// SetApprovalHook sets or clears the destructive Agent ApprovalHook.
func (a *Authorizer) SetApprovalHook(hook ApprovalHook) {
	a.mu.Lock()
	a.approval = hook
	a.mu.Unlock()
}

// Inspect returns operational metadata for Admin introspection.
func (a *Authorizer) Inspect() any {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return map[string]any{
		"rules_count":       len(a.rules),
		"allow_empty_rules": a.allowEmpty,
		"has_approval_hook": a.approval != nil,
	}
}

// Filters implements plugin.FilterProvider on StageServer at PriorityAuthZ.
func (a *Authorizer) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "rbac",
			Plugin:      "security/rbac",
			Priority:    pipeline.PriorityAuthZ,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Interceptor: ServerInterceptor(a),
		},
	}
}

// NewFilter implements plugin.FilterFactory, overlaying per-rule configuration onto a child Authorizer when supplied.
func (a *Authorizer) NewFilter(ctx context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	rf := &rbacRuleFilter{parent: a}
	if cfg != nil && len(cfg.Keys()) > 0 {
		if err := rf.Reload(ctx, cfg); err != nil {
			return nil, err
		}
	}
	return rf, nil
}

type rbacRuleFilter struct {
	parent   *Authorizer
	override atomic.Pointer[Authorizer]
}

var (
	_ pipeline.Interceptor = (*rbacRuleFilter)(nil)
	_ plugin.Reloader      = (*rbacRuleFilter)(nil)
	_ plugin.Inspector     = (*rbacRuleFilter)(nil)
)

func (f *rbacRuleFilter) active() *Authorizer {
	if ov := f.override.Load(); ov != nil {
		return ov
	}
	return f.parent
}

func (f *rbacRuleFilter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		return ServerInterceptor(f.active()).WrapUnary(next)(ctx, req)
	}
}

func (f *rbacRuleFilter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		return ServerInterceptor(f.active()).WrapStream(next)(ctx, s)
	}
}

func (f *rbacRuleFilter) Reload(ctx context.Context, cfg config.Decoder) error {
	if cfg == nil || len(cfg.Keys()) == 0 {
		f.override.Store(nil)
		return nil
	}
	f.parent.mu.RLock()
	baseRules := cloneRules(f.parent.rules)
	baseAllow := f.parent.allowEmpty
	baseApproval := f.parent.approval
	baseLogger := f.parent.logger
	f.parent.mu.RUnlock()

	child := &Authorizer{
		rules:      baseRules,
		allowEmpty: baseAllow,
		approval:   baseApproval,
		logger:     baseLogger,
	}
	if err := child.Reload(ctx, cfg); err != nil {
		return err
	}
	child.initialized = true
	f.override.Store(child)
	return nil
}

func (f *rbacRuleFilter) Inspect() any {
	return f.active().Inspect()
}

func (a *Authorizer) Authorize(ctx context.Context, id *security.Identity, action security.Action) error {
	if id == nil {
		id = &security.Identity{Type: security.PrincipalAnonymous}
	}

	a.mu.RLock()
	rules := a.rules
	allowEmpty := a.allowEmpty
	approval := a.approval
	a.mu.RUnlock()

	if len(rules) == 0 {
		if !allowEmpty {
			return errors.New(errors.CodePermissionDenied, "rbac: no authorization rules configured").
				WithDomain(errors.DomainFramework)
		}
		if action.SideEffect == string(contract.SideEffectDestructive) {
			return errors.Newf(errors.CodePermissionDenied,
				"principal %q denied destructive operation %s/%s under allow_empty_rules=true",
				id.Subject, action.Service, action.Method).
				WithDomain(errors.DomainFramework).
				WithRemediation("Configure explicit RBAC rules to authorize destructive operations.")
		}
	} else {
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

		if !allowed {
			return errors.Newf(errors.CodePermissionDenied,
				"principal %q lacks RBAC permission for %s/%s",
				id.Subject, action.Service, action.Method).
				WithDomain(errors.DomainFramework).
				WithRemediation("Ensure caller Identity has matching scopes and role permissions.")
		}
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
	if !principalMatches(r.Principals, id.Type, r.Deny) {
		return false
	}
	if len(r.Subjects) > 0 && !matchWildcard(r.Subjects, id.Subject, false) {
		return false
	}
	if len(r.Services) > 0 && !matchWildcard(r.Services, act.Service, true) {
		return false
	}
	if len(r.Methods) > 0 && !matchMethod(r.Methods, act.Service, act.Method) {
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

func principalMatches(principals []security.PrincipalType, callerType security.PrincipalType, isDeny bool) bool {
	ct := strings.ToLower(strings.TrimSpace(string(callerType)))
	isAnon := ct == "" || ct == string(security.PrincipalAnonymous)
	if len(principals) == 0 {
		// Allow rules with omitted Principals never grant access to anonymous/unauthenticated
		// callers; explicit "*" or "anonymous" is required. Deny rules with omitted Principals
		// apply to all callers including anonymous.
		if isAnon && !isDeny {
			return false
		}
		return true
	}
	for _, p := range principals {
		ps := strings.ToLower(strings.TrimSpace(string(p)))
		if ps == "*" {
			return true
		}
		if isAnon && ps == string(security.PrincipalAnonymous) {
			return true
		}
		if !isAnon && ps == ct {
			return true
		}
	}
	return false
}

func matchMethod(patterns []string, svc, meth string) bool {
	normSvc := strings.Trim(strings.TrimSpace(svc), "/")
	normMeth := strings.Trim(strings.TrimSpace(meth), "/")
	shortMeth := normMeth
	if normSvc != "" && strings.HasPrefix(normMeth, normSvc+"/") {
		shortMeth = strings.TrimPrefix(normMeth, normSvc+"/")
	}
	fullMeth := normMeth
	if normSvc != "" && !strings.Contains(normMeth, "/") && normMeth != "" {
		fullMeth = normSvc + "/" + normMeth
	}
	for _, p := range patterns {
		pat := strings.Trim(strings.TrimSpace(p), "/")
		if pat == "" {
			continue
		}
		if strings.Contains(pat, "/") {
			if globMatch(pat, fullMeth) || globMatch(pat, normMeth) {
				return true
			}
		} else if globMatch(pat, shortMeth) || globMatch(pat, normMeth) {
			return true
		}
	}
	return false
}

func matchWildcard(patterns []string, target string, trimSlashes bool) bool {
	normTarget := strings.TrimSpace(target)
	if trimSlashes {
		normTarget = strings.Trim(normTarget, "/")
	}
	for _, p := range patterns {
		pat := strings.TrimSpace(p)
		if trimSlashes {
			pat = strings.Trim(pat, "/")
		}
		if pat != "" && globMatch(pat, normTarget) {
			return true
		}
	}
	return false
}

// globMatch implements deterministic, zero-allocation '*' and '?' wildcard matching.
func globMatch(pattern, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}
