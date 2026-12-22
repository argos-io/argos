package config_test

import (
	"testing"

	"github.com/argos-io/argos/core/config"
)

func TestStoreOverrideFlattenRedactDecodeAndFlags(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.SetOverride("svc", map[string]any{
		"host": "override.local",
		"headers": map[string]string{
			"authorization": "Bearer secret-token",
			"x-tenant":      "acme",
		},
	})

	if got := s.Sub("svc").String("host", "default"); got != "override.local" {
		t.Fatalf("flattened override svc.host = %q, want override.local", got)
	}

	// Absent prefix Decode must preserve caller struct defaults.
	type cfg struct {
		Host string `json:"host"`
		Port int    `json:"port"`
	}
	dst := cfg{Host: "keep.local", Port: 9090}
	if err := s.Sub("nonexistent").Decode(&dst); err != nil {
		t.Fatalf("Decode absent prefix: %v", err)
	}
	if dst.Host != "keep.local" || dst.Port != 9090 {
		t.Fatalf("Decode absent prefix clobbered defaults: %+v", dst)
	}

	// map[string]string secret redaction in Explain.
	entries := s.Explain()
	foundAuth := false
	for _, e := range entries {
		if e.Path == "svc.headers.authorization" {
			foundAuth = true
			if e.Value != "***REDACTED***" {
				t.Fatalf("Explain leaked authorization value: %#v", e.Value)
			}
		}
	}
	if !foundAuth {
		// Check nested map value in case stored as map[string]string or map[string]any.
		for _, e := range entries {
			if e.Path == "svc.headers" {
				switch m := e.Value.(type) {
				case map[string]string:
					if m["authorization"] == "***REDACTED***" && m["x-tenant"] == "acme" {
						foundAuth = true
					}
				case map[string]any:
					if m["authorization"] == "***REDACTED***" {
						foundAuth = true
					}
				}
			}
		}
	}
	if !foundAuth {
		t.Fatalf("expected redacted svc.headers.authorization in Explain: %+v", entries)
	}

	// LoadFlags stops at "--" and is atomic on error.
	s2 := config.NewStore()
	if _, err := s2.LoadFlags([]string{"--set", "a.b=1", "--", "--set", "a.c=2"}); err != nil {
		t.Fatalf("LoadFlags with --: %v", err)
	}
	if got := s2.Sub("a").String("b", ""); got != "1" {
		t.Fatalf("a.b = %q, want 1", got)
	}
	if _, ok := s2.Sub("a").Get("c"); ok {
		t.Fatal("LoadFlags must stop parsing at --")
	}

	// Atomic failure must not apply earlier flags in the same call.
	if _, err := s2.LoadFlags([]string{"--set", "atomic.good=yes", "--set", "invalid-no-equals"}); err == nil {
		t.Fatal("expected error for malformed --set flag")
	}
	if _, ok := s2.Sub("atomic").Get("good"); ok {
		t.Fatal("failed LoadFlags must not partially mutate store")
	}

	// RegisterSchema after LoadFlags re-coerces string flags.
	s3 := config.NewStore()
	if _, err := s3.LoadFlags([]string{"--set", "app.port=8081"}); err != nil {
		t.Fatalf("LoadFlags port: %v", err)
	}
	s3.RegisterSchema(config.FieldMeta{Path: "app.port", Type: "integer", Mutability: config.MutabilityStatic})
	v, ok := s3.Sub("app").Get("port")
	if !ok {
		t.Fatal("missing app.port after RegisterSchema")
	}
	if iv, ok := v.(int64); !ok || iv != 8081 {
		t.Fatalf("app.port after RegisterSchema = %#v (%T), want int64(8081)", v, v)
	}
}
