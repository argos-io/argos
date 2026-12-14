package config_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

type fakeYAMLParser struct {
	data map[string]any
}

func (f fakeYAMLParser) Format() string { return "yaml" }
func (f fakeYAMLParser) Parse([]byte) (map[string]any, error) {
	return f.data, nil
}

func TestConfigPrecedenceZeroFileRedactionAndReload(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.RegisterSchema(
		config.FieldMeta{
			Path:       "server.listen",
			Type:       "string",
			Mutability: config.MutabilityStatic,
			Default:    ":8080",
		},
		config.FieldMeta{
			Path:       "telemetry.log_level",
			Type:       "string",
			Mutability: config.MutabilityDynamic,
			Default:    "info",
		},
		config.FieldMeta{
			Path:       "security.api_secret",
			Type:       "string",
			Mutability: config.MutabilityDynamic,
			Sensitive:  true,
			Default:    "default-secret",
		},
		config.FieldMeta{
			Path:       "governance.timeout",
			Type:       "duration",
			Mutability: config.MutabilityDynamic,
			Default:    "5s",
		},
	)

	// Zero-config works immediately.
	if v, ok := s.Get("server.listen"); !ok || v != ":8080" {
		t.Fatalf("expected default :8080, got %v (%v)", v, ok)
	}

	// File < Env < Flag < Override precedence.
	if err := s.LoadBytes(fakeYAMLParser{data: map[string]any{
		"server": map[string]any{"listen": ":8081"},
		"telemetry": map[string]any{
			"log_level": "warn",
		},
		"security": map[string]any{
			"api_secret": "super-secret-token",
		},
	}}, []byte("unused"), "argos.yaml"); err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	s.LoadEnv("ARGOS", []string{
		"ARGOS_SERVER_LISTEN=:8082",
		"ARGOS_TELEMETRY_LOG_LEVEL=error",
	})

	cfgPath, err := s.LoadFlags([]string{
		"--config", "argos.yaml",
		"--set", "telemetry.log_level=debug",
		"--listen=:8083",
	})
	if err != nil {
		t.Fatalf("LoadFlags failed: %v", err)
	}
	if cfgPath != "argos.yaml" {
		t.Fatalf("expected --config=argos.yaml, got %q", cfgPath)
	}

	// Flag beats Env and File.
	if v, _ := s.Get("server.listen"); v != ":8083" {
		t.Fatalf("expected flag :8083, got %v", v)
	}
	if v, _ := s.Get("telemetry.log_level"); v != "debug" {
		t.Fatalf("expected flag debug, got %v", v)
	}

	// Override beats Flag.
	s.SetOverride("server.listen", ":9090")
	if v, _ := s.Get("server.listen"); v != ":9090" {
		t.Fatalf("expected override :9090, got %v", v)
	}

	// Explain redacts Sensitive fields.
	entries := s.Explain()
	var foundSecret bool
	for _, e := range entries {
		if e.Path == "security.api_secret" {
			foundSecret = true
			if e.Value != "***REDACTED***" {
				t.Fatalf("expected sensitive value redacted, got %v", e.Value)
			}
			if e.Source != config.SourceFile {
				t.Fatalf("expected source file, got %v", e.Source)
			}
		}
	}
	if !foundSecret {
		t.Fatalf("missing security.api_secret in Explain()")
	}

	// Sub decoder & Duration decoding.
	if dur := s.Sub("governance").Duration("timeout", time.Second); dur != 5*time.Second {
		t.Fatalf("expected 5s duration, got %v", dur)
	}

	// JSON Schema export is valid JSON.
	schemaBytes, err := s.JSONSchema()
	if err != nil {
		t.Fatalf("JSONSchema failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(schemaBytes, &parsed); err != nil {
		t.Fatalf("invalid JSONSchema: %v", err)
	}

	// Reload rejects static field modifications cleanly.
	err = s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("server.listen", ":9999")
		return nil
	}, nil)
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on static reload, got %v", err)
	}
	if v, _ := s.Get("server.listen"); v != ":9090" {
		t.Fatalf("failed static reload mutated store: %v", v)
	}

	// Reload succeeds for dynamic fields.
	var notified []string
	err = s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("telemetry.log_level", "warn")
		return nil
	}, func(_ context.Context, changed []string, _ *config.Store) error {
		notified = changed
		return nil
	})
	if err != nil {
		t.Fatalf("dynamic reload failed: %v", err)
	}
	if len(notified) != 1 || notified[0] != "telemetry.log_level" {
		t.Fatalf("unexpected changed paths: %v", notified)
	}
	if v, _ := s.Get("telemetry.log_level"); v != "warn" {
		t.Fatalf("expected updated log_level=warn, got %v", v)
	}
	if !strings.Contains(string(schemaBytes), "x-mutability") {
		t.Fatalf("expected x-mutability in JSONSchema")
	}
}

func TestConfigMapDecoderBracketPathsAndDynamicNestedReload(t *testing.T) {
	t.Parallel()

	dec := config.NewMapDecoder(map[string]any{
		"qps":    250,
		"burst":  50,
		"window": "2s",
		"nested": map[string]any{"mode": "strict"},
	})
	if dec.Int("qps", 0) != 250 || dec.Duration("window", 0) != 2*time.Second || dec.Sub("nested").String("mode", "") != "strict" {
		t.Fatalf("unexpected MapDecoder values")
	}

	s := config.NewStore()
	s.RegisterSchema(
		config.FieldMeta{Path: "filters.server", Type: "array", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "server.listen", Type: "string", Mutability: config.MutabilityStatic, Default: ":8080"},
	)
	if _, err := s.LoadFlags([]string{
		"--set", "filters.server[0].name=rl",
		"--set", "filters.server[0].config.qps=50",
	}); err != nil {
		t.Fatalf("LoadFlags bracket path failed: %v", err)
	}
	if v, ok := s.Get("filters.server.0.config.qps"); !ok || v != int64(50) {
		t.Fatalf("expected normalized bracket path value 50, got %v (%v)", v, ok)
	}

	// Dynamic child paths under registered dynamic array/object should reload cleanly.
	if err := s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("filters.server[0].config.qps", 120)
		return nil
	}, nil); err != nil {
		t.Fatalf("expected dynamic nested reload to succeed, got: %v", err)
	}
	if v, _ := s.Get("filters.server[0].config.qps"); v != 120 {
		t.Fatalf("expected reloaded qps 120, got %v", v)
	}

	// Unregistered paths remain static and rejected on Reload.
	err := s.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("unknown.section.key", "bad")
		return nil
	}, nil)
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on unregistered path, got %v", err)
	}
}

