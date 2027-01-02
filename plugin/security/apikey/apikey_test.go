package apikey_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/security/apikey"
)

type testStream struct {
	ctx  context.Context
	meta message.Metadata
}

func (s *testStream) Context() context.Context         { return s.ctx }
func (s *testStream) Meta() message.Metadata           { return s.meta }
func (s *testStream) Session() message.SessionView     { return nil }
func (s *testStream) Send(*message.Envelope) error     { return nil }
func (s *testStream) Recv() (*message.Envelope, error) { return nil, nil }
func (s *testStream) CloseSend() error                 { return nil }

func TestAPIKeyAuthenticateInterceptorAndRotation(t *testing.T) {
	t.Parallel()

	auth := apikey.NewAuthenticator(apikey.WithEntries(
		apikey.KeyEntry{
			Key: "secret-agent-key",
			Identity: security.Identity{
				Subject: "planner-agent",
				Type:    security.PrincipalAgent,
				Scopes:  []string{"orders:read", "orders:write"},
			},
		},
	))
	itc := apikey.ServerInterceptor(auth)

	// Missing / wrong key -> CodeUnauthenticated
	unaryH := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		id, ok := security.IdentityFromContext(ctx)
		if !ok {
			t.Fatal("missing Identity on authenticated Unary ctx")
		}
		return &message.Envelope{Body: id}, nil
	})
	if _, err := unaryH(t.Context(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated on missing key, got %v", err)
	}
	if _, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"authorization": []string{"Bearer wrong-key"}},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated on wrong key, got %v", err)
	}

	// Valid Bearer key + client x-delegated-by: header is ignored by default
	// (it is unauthenticated, spoofable input).
	resp, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{
			"authorization":  []string{"Bearer secret-agent-key"},
			"x-delegated-by": []string{"alice@example.com"},
		},
	})
	if err != nil {
		t.Fatalf("authenticated call failed: %v", err)
	}
	id := resp.Body.(*security.Identity)
	if id.Subject != "planner-agent" || id.Type != security.PrincipalAgent || id.DelegatedBy != "" {
		t.Fatalf("unexpected authenticated identity (delegation must be ignored by default): %+v", id)
	}

	// Stream auth via x-api-key injects Identity onto s.Context()
	streamH := itc.WrapStream(func(ctx context.Context, s pipeline.Stream) error {
		idCtx, ok := security.IdentityFromContext(ctx)
		idStream, okS := security.IdentityFromContext(s.Context())
		if !ok || !okS || idCtx.Subject != "planner-agent" || idStream.Subject != "planner-agent" {
			t.Fatalf("stream Identity missing: ok=%v okS=%v", ok, okS)
		}
		return nil
	})
	if err := streamH(t.Context(), &testStream{
		ctx:  t.Context(),
		meta: message.Metadata{"x-api-key": []string{"secret-agent-key"}},
	}); err != nil {
		t.Fatalf("authenticated stream failed: %v", err)
	}

	// Key rotation invalidates old key and enables new key
	auth.UpdateKeys([]apikey.KeyEntry{
		{Key: "rotated-human-key", Identity: security.Identity{Subject: "bob", Type: security.PrincipalHuman}},
	})
	if _, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-api-key": []string{"secret-agent-key"}},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected old key invalid after rotation, got %v", err)
	}
	r2, err := unaryH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-api-key": []string{"rotated-human-key"}},
	})
	if err != nil || r2.Body.(*security.Identity).Subject != "bob" {
		t.Fatalf("rotated key failed: resp=%+v err=%v", r2, err)
	}
}

func TestAPIKeyDescriptorSensitiveSchemaAppReloadAndFilterFactory(t *testing.T) {
	t.Parallel()

	desc := apikey.Descriptor()
	if desc.Ref.Kind != plugin.KindSecurity || desc.Ref.Name != "apikey" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}

	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"keys", "entries", "header", "trusted_delegation_header"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}
	keysProp, _ := props["keys"].(map[string]any)
	keysItems, _ := keysProp["items"].(map[string]any)
	if keysProp["x-sensitive"] != true || keysItems["x-sensitive"] != true {
		t.Fatalf("expected keys and keys.items marked x-sensitive: %+v", keysProp)
	}
	entriesProp, _ := props["entries"].(map[string]any)
	entriesItems, _ := entriesProp["items"].(map[string]any)
	entriesItemProps, _ := entriesItems["properties"].(map[string]any)
	entryKeyProp, _ := entriesItemProps["key"].(map[string]any)
	if entryKeyProp["x-sensitive"] != true {
		t.Fatalf("expected entries.items.properties.key marked x-sensitive: %+v", entriesProp)
	}

	// Reject malformed boolean / empty key in Descriptor.New.
	for _, bad := range []map[string]any{
		{"trusted_delegation_header": "invalid"},
		{"keys": []string{""}},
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
		config.FieldMeta{Path: "security.apikey.header", Type: "string", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "security.apikey.trusted_delegation_header", Type: "boolean", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "security.apikey.keys", Type: "array", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "security.apikey.entries", Type: "array", Mutability: config.MutabilityDynamic},
	)
	cfg.SetDefault("security.apikey.keys", []any{"raw-string-key-1"})
	cfg.SetDefault("security.apikey.entries", []any{
		map[string]any{"key": "structured-secret-2", "subject": "agent-2", "type": "agent"},
	})
	cfg.SetDefault("security.apikey.trusted_delegation_header", true)

	srv := server.New()
	a := app.FromConfig(cfg,
		app.WithCatalog(cat),
		app.WithEnabledPlugins(desc.Ref),
		app.WithServers(srv),
	)

	// Offline Explain BEFORE Start must redact both security.apikey.keys and entries[].key.
	for _, entry := range a.Config().Explain() {
		switch entry.Path {
		case "security.apikey.keys":
			if !entry.Sensitive || entry.Value != "***REDACTED***" {
				t.Fatalf("expected security.apikey.keys redacted offline, got %+v", entry)
			}
		case "security.apikey.entries":
			arr := entry.Value.([]any)
			item := arr[0].(map[string]any)
			if item["key"] != "***REDACTED***" || item["subject"] != "agent-2" {
				t.Fatalf("expected entries[].key redacted while preserving subject, got %+v", item)
			}
		}
	}

	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	specs := srv.FilterChain().Specs()
	if len(specs) != 1 || specs[0].Priority != pipeline.PriorityAuthN {
		t.Fatalf("expected StageServer apikey filter at PriorityAuthN, got %+v", specs)
	}

	h := srv.FilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageServer}, func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		id, _ := security.IdentityFromContext(ctx)
		return &message.Envelope{Body: id}, nil
	})

	// String key from keys[] works.
	resp, err := h(t.Context(), &message.Envelope{Meta: message.Metadata{"x-api-key": {"raw-string-key-1"}}})
	if err != nil || resp.Body.(*security.Identity).Type != security.PrincipalService {
		t.Fatalf("string key auth failed: resp=%+v err=%v", resp, err)
	}

	// Structured entry with trusted_delegation_header=true propagates DelegatedBy.
	resp, err = h(t.Context(), &message.Envelope{Meta: message.Metadata{
		"x-api-key":      {"structured-secret-2"},
		"x-delegated-by": {"human-bob"},
	}})
	if err != nil || resp.Body.(*security.Identity).DelegatedBy != "human-bob" {
		t.Fatalf("structured entry auth failed: resp=%+v err=%v", resp, err)
	}

	// Hot Reload rotates keys and header name.
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("security.apikey.header", "x-gateway-token")
		draft.SetOverride("security.apikey.keys", []any{"rotated-gw-key"})
		draft.SetOverride("security.apikey.entries", []any{})
		return nil
	}); err != nil {
		t.Fatalf("App.Reload: %v", err)
	}
	if _, err := h(t.Context(), &message.Envelope{Meta: message.Metadata{"x-api-key": {"raw-string-key-1"}}}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected old key invalidated after Reload, got %v", err)
	}
	if _, err := h(t.Context(), &message.Envelope{Meta: message.Metadata{"x-gateway-token": {"rotated-gw-key"}}}); err != nil {
		t.Fatalf("expected new rotated header+key accepted, got %v", err)
	}

	// FilterFactory per-rule instantiation & Reload.
	inst, _ := a.Resolve(desc.Ref)
	ff := inst.(plugin.FilterFactory)
	rf, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
		"header": "x-rule-key",
		"keys":   []string{"rule-k1"},
	}))
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if err := rf.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"header": "x-rule-key",
		"keys":   []string{"rule-k2"},
	})); err != nil {
		t.Fatalf("rf.Reload: %v", err)
	}
	_, err = rf.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})(t.Context(), &message.Envelope{Meta: message.Metadata{"x-rule-key": {"rule-k2"}}})
	if err != nil {
		t.Fatalf("reloaded rule filter rejected valid key: %v", err)
	}
}

func TestAPIKeyReloadRevokesDeletedKeys(t *testing.T) {
	t.Parallel()

	auth, err := apikey.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
		"keys": []string{"old-secret"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer old-secret"}}); err != nil {
		t.Fatalf("expected old-secret valid before Reload, got %v", err)
	}
	if err := auth.Reload(t.Context(), config.NewMapDecoder(map[string]any{})); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer old-secret"}}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected old-secret revoked immediately after Reload omits keys, got %v", err)
	}
}

func TestAPIKeyPreHashedSHA256(t *testing.T) {
	t.Parallel()

	digest := apikey.HashKey("agent-secret-1")
	auth := apikey.NewAuthenticator(apikey.WithEntries(
		apikey.KeyEntry{
			KeySHA256: digest,
			Identity:  security.Identity{Subject: "agent-1", Type: security.PrincipalAgent},
		},
		apikey.KeyEntry{
			KeySHA256: "SHA256:" + apikey.HashKey("agent-secret-2"),
			Identity:  security.Identity{Subject: "agent-2", Type: security.PrincipalAgent},
		},
	))

	id, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer agent-secret-1"}})
	if err != nil || id.Subject != "agent-1" {
		t.Fatalf("expected agent-1 from lowercase hex digest, got id=%+v err=%v", id, err)
	}
	id2, err := auth.Authenticate(t.Context(), map[string][]string{"x-api-key": {"agent-secret-2"}})
	if err != nil || id2.Subject != "agent-2" {
		t.Fatalf("expected agent-2 from sha256:-prefixed digest, got id=%+v err=%v", id2, err)
	}
	if _, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer wrong"}}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated for wrong token, got %v", err)
	}

	// Inspect must count hashed keys and never leak digests.
	insp := auth.Inspect().(map[string]any)
	if insp["configured_keys"] != 2 {
		t.Fatalf("expected configured_keys=2, got %+v", insp)
	}
	inspRaw, _ := json.Marshal(insp)
	if len(digest) == 64 && json.Valid(inspRaw) && string(inspRaw) != "" {
		if containsSubstr(string(inspRaw), digest) {
			t.Fatalf("Inspect leaked key digest: %s", inspRaw)
		}
	}

	// Rotation mixing plaintext and pre-hashed keys.
	auth.UpdateKeys([]apikey.KeyEntry{
		{Key: "plain-k", Identity: security.Identity{Subject: "plain"}},
		{KeySHA256: apikey.HashKey("hash-k"), Identity: security.Identity{Subject: "hashed"}},
	})
	if id, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer plain-k"}}); err != nil || id.Subject != "plain" {
		t.Fatalf("plain key failed after rotation: id=%+v err=%v", id, err)
	}
	if id, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer hash-k"}}); err != nil || id.Subject != "hashed" {
		t.Fatalf("hashed key failed after rotation: id=%+v err=%v", id, err)
	}

	// Reload accepts valid key_sha256 entries.
	if err := auth.Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"entries": []map[string]any{
			{"key_sha256": apikey.HashKey("cfg-secret"), "subject": "cfg-agent", "type": "agent"},
		},
	})); err != nil {
		t.Fatalf("Reload with key_sha256 failed: %v", err)
	}
	if id, err := auth.Authenticate(t.Context(), map[string][]string{"authorization": {"Bearer cfg-secret"}}); err != nil || id.Subject != "cfg-agent" {
		t.Fatalf("expected cfg-agent, got id=%+v err=%v", id, err)
	}

	// Reload rejects invalid entries.
	badConfigs := []map[string]any{
		{"entries": []map[string]any{{"subject": "empty"}}},
		{"entries": []map[string]any{{"key": "a", "key_sha256": digest, "subject": "both"}}},
		{"entries": []map[string]any{{"key_sha256": "not-hex", "subject": "bad-hex"}}},
		{"entries": []map[string]any{{"key_sha256": "abcd", "subject": "short"}}},
	}
	for i, bc := range badConfigs {
		if err := auth.Reload(t.Context(), config.NewMapDecoder(bc)); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("bad config[%d] expected InvalidArgument, got %v", i, err)
		}
	}
}

func containsSubstr(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && func() bool {
		for i := 0; i <= len(s)-len(sub); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	}()
}

