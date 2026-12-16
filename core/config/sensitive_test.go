package config_test

import (
	"testing"

	"github.com/argos-io/argos/core/config"
)

func TestIsSensitiveName(t *testing.T) {
	t.Parallel()
	for path, want := range map[string]bool{
		"security.jwt.hmac_secret":   true,
		"plugin.x.API_KEY":           true,
		"auth.key":                   true,
		"auth.signing-key":           true,
		"db.password":                true,
		"kafka.sasl.access_key_id":   true,
		"oauth.refresh_token":        true,
		"server.listen":              false,
		"cache.keyspace":             false,
		"telemetry.log_level":        false,
		"security.secretless.listen": false, // only the last segment counts
	} {
		if got := config.IsSensitiveName(path); got != want {
			t.Errorf("IsSensitiveName(%q) = %v, want %v", path, got, want)
		}
	}
}

func TestMarkSensitiveRedactsSubtreeWithoutTouchingSchema(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.SetOverride("codec.vault.endpoint", "https://vault")
	s.SetOverride("codec.vault.auth.role", "reader")
	s.SetOverride("codec.other.role", "visible")
	s.MarkSensitive("Codec.Vault.Auth")

	got := map[string]config.Entry{}
	for _, e := range s.Explain() {
		got[e.Path] = e
	}
	if e := got["codec.vault.auth.role"]; !e.Sensitive || e.Value != "***REDACTED***" {
		t.Fatalf("marked subtree not redacted: %+v", e)
	}
	if e := got["codec.vault.endpoint"]; e.Sensitive || e.Value != "https://vault" {
		t.Fatalf("sibling unexpectedly redacted: %+v", e)
	}
	if e := got["codec.other.role"]; e.Sensitive {
		t.Fatalf("unrelated path redacted: %+v", e)
	}
	// Marking does not register schema (mutability stays the static default
	// and JSON Schema export is unaffected) and survives Clone.
	if e := got["codec.vault.auth.role"]; e.Mutability != config.MutabilityStatic {
		t.Fatalf("mutability changed: %q", e.Mutability)
	}
	for _, e := range s.Clone().Explain() {
		if e.Path == "codec.vault.auth.role" && !e.Sensitive {
			t.Fatal("sensitivity lost on Clone")
		}
	}
	if v, ok := s.Get("codec.vault.auth.role"); !ok || v != "reader" {
		t.Fatalf("Get must return the real value, got %v %v", v, ok)
	}
}
