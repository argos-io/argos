package rbac_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/security/rbac"
)

func TestRBACEmptyRulesFailClosedDefaultAndAllowEmptyOptIn(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	// 1. Default (allowEmpty == false): empty rule set fails closed with CodePermissionDenied.
	authzClosed := rbac.NewAuthorizer(rbac.WithLogger(logger))
	if !strings.Contains(buf.String(), "empty rule set") {
		t.Fatalf("expected warning on empty rule set, got %q", buf.String())
	}
	err := authzClosed.Authorize(t.Context(), &security.Identity{
		Subject: "alice",
		Type:    security.PrincipalHuman,
	}, security.Action{Service: "svc", Method: "Op", SideEffect: string(contract.SideEffectReadOnly)})
	ae := errors.From(err)
	if ae == nil || ae.Code != errors.CodePermissionDenied || ae.Domain != errors.DomainFramework || ae.Message != "rbac: no authorization rules configured" {
		t.Fatalf("expected fail-closed CodePermissionDenied, got %+v", err)
	}

	// 2. Explicit opt-in WithAllowEmptyRules(true): warns and allows non-destructive calls,
	// while still enforcing the PrincipalAgent destructive guard.
	buf.Reset()
	authzOpen := rbac.NewAuthorizer(rbac.WithLogger(logger), rbac.WithAllowEmptyRules(true))
	if !strings.Contains(buf.String(), "empty rule set") {
		t.Fatalf("expected slog.Warn on empty rule set with allow_empty_rules=true, got %q", buf.String())
	}
	if err := authzOpen.Authorize(t.Context(), &security.Identity{
		Subject: "alice",
		Type:    security.PrincipalHuman,
	}, security.Action{Service: "svc", Method: "Op"}); err != nil {
		t.Fatalf("human should be permitted when WithAllowEmptyRules(true), got %v", err)
	}
	if err := authzOpen.Authorize(t.Context(), &security.Identity{
		Subject: "agent-1",
		Type:    security.PrincipalAgent,
	}, security.Action{Service: "svc", Method: "Drop", SideEffect: string(contract.SideEffectDestructive)}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("agent destructive guard must still apply under allow_empty_rules=true, got %v", err)
	}

	// 3. Non-empty rule set does NOT warn.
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

func TestRBACAnonymousGuardWildcardNormalizationAndReloadZeroRulesWarn(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	authz := rbac.NewAuthorizer(
		rbac.WithLogger(logger),
		rbac.WithRules(rbac.Rule{
			Name:     "authenticated-order-gets",
			Services: []string{"/order.v1.*Service/"},
			Methods:  []string{"/Get?rder*/"},
		}),
	)

	act := security.Action{Service: "/order.v1.OrderService/", Method: "/GetOrders/"}

	// 1. Empty Rule.Principals matches authenticated principals, NEVER nil/anonymous/empty-type principals.
	if err := authz.Authorize(t.Context(), &security.Identity{Subject: "alice", Type: security.PrincipalHuman}, act); err != nil {
		t.Fatalf("expected authenticated human to match normalized wildcard rule, got %v", err)
	}
	for _, anon := range []*security.Identity{
		nil,
		{Type: security.PrincipalAnonymous},
		{Subject: "untyped", Type: ""},
	} {
		if err := authz.Authorize(t.Context(), anon, act); errors.CodeOf(err) != errors.CodePermissionDenied {
			t.Fatalf("anonymous/empty principal %+v must NOT match rule with empty Principals, got %v", anon, err)
		}
	}

	// Explicit "anonymous" or "*" in Rule.Principals allows anonymous callers.
	for _, p := range []security.PrincipalType{security.PrincipalAnonymous, "*"} {
		authz.UpdateRules([]rbac.Rule{{
			Name:       "public-health",
			Principals: []security.PrincipalType{p},
			Services:   []string{"order.v1.*"},
			Methods:    []string{"Get*"},
		}})
		if err := authz.Authorize(t.Context(), nil, act); err != nil {
			t.Fatalf("explicit principal %q should permit anonymous caller, got %v", p, err)
		}
	}

	// 2. Updating or reloading to 0 rules emits an operational warning.
	buf.Reset()
	authz.UpdateRules(nil)
	if !strings.Contains(buf.String(), "empty rule set") {
		t.Fatalf("expected slog.Warn when UpdateRules clears to 0 rules, got %q", buf.String())
	}

	buf.Reset()
	if err := authz.Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"rules": []any{},
	})); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if !strings.Contains(buf.String(), "empty rule set") {
		t.Fatalf("expected slog.Warn when Reload updates to 0 rules, got %q", buf.String())
	}
}

func TestRBACDescriptorAppReloadFilterFactoryAndSchema(t *testing.T) {
	t.Parallel()

	desc := rbac.Descriptor()
	if desc.Ref.Kind != plugin.KindSecurity || desc.Ref.Name != "rbac" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"allow_empty_rules", "rules"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	// Invalid config rejected with CodeInvalidArgument.
	for _, bad := range []map[string]any{
		{"allow_empty_rules": "invalid"},
		{"rules": "not-an-array"},
	} {
		if _, err := desc.New(t.Context(), config.NewMapDecoder(bad), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %v, got %v", bad, err)
		}
	}

	cat := plugin.NewCatalog()
	if err := cat.Register(desc); err != nil {
		t.Fatal(err)
	}

	cfg := config.NewStore()
	cfg.RegisterSchema(
		config.FieldMeta{Path: "security.rbac.allow_empty_rules", Type: "boolean", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "security.rbac.rules", Type: "array", Mutability: config.MutabilityDynamic},
	)
	srv := server.New()
	a := app.FromConfig(cfg,
		app.WithCatalog(cat),
		app.WithEnabledPlugins(desc.Ref),
		app.WithServers(srv),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	specs := srv.FilterChain().Specs()
	if len(specs) != 1 || specs[0].Priority != pipeline.PriorityAuthZ {
		t.Fatalf("expected StageServer rbac filter at PriorityAuthZ, got %+v", specs)
	}

	callCtx := pipeline.WithCallInfo(
		security.WithIdentity(t.Context(), &security.Identity{
			Subject: "alice",
			Type:    security.PrincipalHuman,
			Scopes:  []string{"orders:read"},
		}),
		pipeline.CallInfo{Stage: pipeline.StageServer, Service: "order.v1.OrderService", Method: "GetOrder"},
	)
	h := srv.FilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageServer}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{Body: "ok"}, nil
	})

	// Zero-config default is fail-closed.
	if _, err := h(callCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected fail-closed PermissionDenied with 0 rules, got %v", err)
	}

	// Reload allow_empty_rules=true -> allows non-destructive call.
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("security.rbac.allow_empty_rules", true)
		return nil
	}); err != nil {
		t.Fatalf("App.Reload allow_empty_rules: %v", err)
	}
	if _, err := h(callCtx, &message.Envelope{}); err != nil {
		t.Fatalf("expected call allowed after allow_empty_rules=true Reload, got %v", err)
	}

	// Reload allow_empty_rules=false + explicit rule -> enforces rule scope.
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("security.rbac.allow_empty_rules", false)
		draft.SetOverride("security.rbac.rules", []any{
			map[string]any{
				"name":            "require-admin",
				"principals":      []string{"human"},
				"required_scopes": []string{"orders:admin"},
			},
		})
		return nil
	}); err != nil {
		t.Fatalf("App.Reload rules: %v", err)
	}
	if _, err := h(callCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied without orders:admin scope, got %v", err)
	}

	// FilterFactory per-rule instantiation & Reload.
	inst, _ := a.Resolve(desc.Ref)
	ff := inst.(plugin.FilterFactory)
	rf, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
		"rules": []map[string]any{
			{"name": "allow-readers", "principals": []string{"human"}, "required_scopes": []string{"orders:read"}},
		},
	}))
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if _, err := rf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})(callCtx, &message.Envelope{}); err != nil {
		t.Fatalf("per-rule filter should permit orders:read, got %v", err)
	}
	if err := rf.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"allow_empty_rules": false,
		"rules":             []any{},
	})); err != nil {
		t.Fatalf("rf.Reload: %v", err)
	}
	if _, err := rf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})(callCtx, &message.Envelope{}); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("per-rule reloaded empty rules should fail closed, got %v", err)
	}
}

func TestRBACAllowEmptyDeniesDestructiveAllPrincipalsAndReloadRevokes(t *testing.T) {
	t.Parallel()

	// A2: len(rules)==0 && allow_empty_rules==true denies SideEffectDestructive for ALL principals,
	// even if an Agent approval hook is registered.
	authz := rbac.NewAuthorizer(
		rbac.WithAllowEmptyRules(true),
		rbac.WithAgentApprovalHook(func(context.Context, *security.Identity, security.Action) error { return nil }),
	)
	for _, p := range []*security.Identity{
		nil,
		{Subject: "anon", Type: security.PrincipalAnonymous},
		{Subject: "alice", Type: security.PrincipalHuman},
		{Subject: "svc", Type: security.PrincipalService},
		{Subject: "agent-1", Type: security.PrincipalAgent},
	} {
		err := authz.Authorize(t.Context(), p, security.Action{
			Service:    "db.v1.Admin",
			Method:     "DropTable",
			SideEffect: string(contract.SideEffectDestructive),
		})
		if errors.CodeOf(err) != errors.CodePermissionDenied {
			t.Fatalf("principal %+v must be denied SideEffectDestructive under allow_empty_rules=true, got %v", p, err)
		}
	}
	// Reload revokes previously loaded rules when removed from config.
	authzCfg, err := rbac.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
		"rules": []map[string]any{{"name": "allow-human", "principals": []string{"human"}}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	human := &security.Identity{Subject: "alice", Type: security.PrincipalHuman}
	act := security.Action{Service: "svc", Method: "Get", SideEffect: string(contract.SideEffectReadOnly)}
	if err := authzCfg.Authorize(t.Context(), human, act); err != nil {
		t.Fatalf("expected human allowed before reload, got %v", err)
	}
	if err := authzCfg.Reload(t.Context(), config.NewMapDecoder(map[string]any{})); err != nil {
		t.Fatal(err)
	}
	if err := authzCfg.Authorize(t.Context(), human, act); errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected deleted rule revoked immediately on Reload, got %v", err)
	}
}

