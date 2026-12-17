package apikey_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/apikey"
)

func TestDelegationHeaderIgnoredByDefaultAndOptIn(t *testing.T) {
	t.Parallel()

	entries := []apikey.KeyEntry{
		{Key: "agent-key", Identity: security.Identity{Subject: "agent", Type: security.PrincipalAgent}},
		{Key: "human-key", Identity: security.Identity{Subject: "bob", Type: security.PrincipalHuman}},
		{Key: "fixed-key", Identity: security.Identity{Subject: "agent2", Type: security.PrincipalAgent, DelegatedBy: "carol"}},
	}
	meta := func(key string) map[string][]string {
		return map[string][]string{"x-api-key": {key}, "X-Delegated-By": {"mallory"}}
	}

	def := apikey.NewAuthenticator(apikey.WithEntries(entries...))
	for _, key := range []string{"agent-key", "human-key"} {
		id, err := def.Authenticate(t.Context(), meta(key))
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if id.DelegatedBy != "" {
			t.Fatalf("%s: spoofed delegation accepted by default: %+v", key, id)
		}
	}
	id, err := def.Authenticate(t.Context(), meta("fixed-key"))
	if err != nil || id.DelegatedBy != "carol" {
		t.Fatalf("configured delegation must be preserved and not overridden: %+v err=%v", id, err)
	}

	trusted := apikey.NewAuthenticator(apikey.WithEntries(entries...), apikey.WithTrustedDelegationHeader(true))
	if id, err := trusted.Authenticate(t.Context(), meta("agent-key")); err != nil || id.DelegatedBy != "mallory" {
		t.Fatalf("opt-in must honor header for agents: %+v err=%v", id, err)
	}
	if id, err := trusted.Authenticate(t.Context(), meta("human-key")); err != nil || id.DelegatedBy != "" {
		t.Fatalf("human principals must never carry header delegation: %+v err=%v", id, err)
	}

	// Reload can toggle trust off again.
	if err := trusted.Reload(t.Context(), config.NewMapDecoder(map[string]any{"trust_delegation_header": false})); err != nil {
		t.Fatal(err)
	}
	if id, err := trusted.Authenticate(t.Context(), meta("agent-key")); err != nil || id.DelegatedBy != "" {
		t.Fatalf("reload must disable header trust: %+v err=%v", id, err)
	}
}

func TestAPIKeyReloadKeyRotationAndInterceptorDelegationStrip(t *testing.T) {
	t.Parallel()

	auth := apikey.NewAuthenticator(apikey.WithEntries(
		apikey.KeyEntry{Key: "old-k", Identity: security.Identity{Subject: "old", Type: security.PrincipalAgent}},
	))

	// 1. ServerInterceptor strips untrusted inbound X-Delegated-By from downstream req.Meta & s.Meta().
	var sawUnaryDelegated, sawStreamDelegated string
	itc := apikey.ServerInterceptor(auth)
	uH := itc.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		sawUnaryDelegated = req.Meta.Get(apikey.DelegationHeader)
		return &message.Envelope{}, nil
	})
	origReq := &message.Envelope{
		Meta: message.Metadata{
			"x-api-key":      {"old-k"},
			"x-delegated-by": {"spoofed-lower"},
			"X-Delegated-By": {"spoofed-mallory"},
		},
	}
	if _, err := uH(t.Context(), origReq); err != nil {
		t.Fatalf("unary auth failed: %v", err)
	}
	if sawUnaryDelegated != "" {
		t.Fatalf("expected untrusted x-delegated-by stripped on Unary, got %q", sawUnaryDelegated)
	}
	if origReq.Meta.Get("x-delegated-by") != "spoofed-lower" || origReq.Meta["X-Delegated-By"][0] != "spoofed-mallory" {
		t.Fatal("interceptor must not mutate caller-owned request Meta")
	}

	sH := itc.WrapStream(func(_ context.Context, s pipeline.Stream) error {
		sawStreamDelegated = s.Meta().Get(apikey.DelegationHeader)
		return nil
	})
	if err := sH(t.Context(), &testStream{
		ctx:  t.Context(),
		meta: message.Metadata{"x-api-key": {"old-k"}, "X-Delegated-By": {"spoofed-stream"}},
	}); err != nil {
		t.Fatalf("stream auth failed: %v", err)
	}
	if sawStreamDelegated != "" {
		t.Fatalf("expected untrusted x-delegated-by stripped on Stream, got %q", sawStreamDelegated)
	}

	// 2. Reload dynamically rotates keys ("keys" and "entries") and rejects empty keys.
	if err := auth.Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"keys": []map[string]any{{"key": "   ", "subject": "bad"}},
	})); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for empty key in Reload, got %v", err)
	}
	if err := auth.Reload(t.Context(), config.NewMapDecoder(map[string]any{
		"trust_delegation_header": true,
		"keys": []map[string]any{
			{
				"key":     "new-short",
				"subject": "agent-rotated",
				"type":    "agent",
				"scopes":  []string{"orders:read"},
			},
		},
		"entries": []map[string]any{
			{
				"key": "new-very-long-api-key-value-for-digest-comparison",
				"identity": map[string]any{
					"subject": "svc-rotated",
					"type":    "service",
				},
			},
		},
	})); err != nil {
		t.Fatalf("Reload key rotation failed: %v", err)
	}
	if _, err := auth.Authenticate(t.Context(), map[string][]string{"x-api-key": {"old-k"}}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("old key must be rejected after Reload, got %v", err)
	}
	// With trust_delegation_header=true and PrincipalAgent, legitimate delegation header is preserved.
	if _, err := uH(t.Context(), &message.Envelope{
		Meta: message.Metadata{"x-api-key": {"new-short"}, "x-delegated-by": {"alice"}},
	}); err != nil || sawUnaryDelegated != "alice" {
		t.Fatalf("trusted delegation header should be preserved, saw=%q err=%v", sawUnaryDelegated, err)
	}
	idSvc, err := auth.Authenticate(t.Context(), map[string][]string{"x-api-key": {"new-very-long-api-key-value-for-digest-comparison"}})
	if err != nil || idSvc.Subject != "svc-rotated" {
		t.Fatalf("rotated entries key failed: id=%+v err=%v", idSvc, err)
	}
}
