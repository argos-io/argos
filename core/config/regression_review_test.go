package config_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/config"
)

func TestDraftIsolationAfterCommit(t *testing.T) {
	t.Parallel()
	s := config.NewStore()
	s.RegisterSchema(config.FieldMeta{Path: "port", Type: "integer", Mutability: config.MutabilityStatic}, config.FieldMeta{Path: "level", Type: "string", Mutability: config.MutabilityDynamic})
	s.SetDefault("port", 8000)
	s.SetDefault("level", "info")
	var retained *config.Store
	err := s.Reload(t.Context(), func(d *config.Store) error { retained = d; d.SetOverride("level", "debug"); return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	retained.SetOverride("port", 9000)
	if v, _ := s.Get("port"); v != 8000 {
		t.Fatal(v)
	}
	err = s.Reload(t.Context(), func(d *config.Store) error { d.SetOverride("level", "warn"); return nil }, func(_ context.Context, _ []string, _ *config.Store) error { s.SetOverride("other", "new"); return nil })
	if v, _ := s.Get("other"); err != nil || v != "new" {
		t.Fatalf("other=%v err=%v", v, err)
	}
}

func TestMapDecoderRejectsAmbiguousPaths(t *testing.T) {
	t.Parallel()
	data := map[string]any{"a.b": 1, "a": map[string]any{"b": 2}, "other": 3}
	if d, err := config.NewMapDecoderChecked(data); err == nil || d != nil {
		t.Fatalf("ambiguous configuration: %v, %v", d, err)
	}
	if keys := config.NewMapDecoder(data).Keys(); len(keys) != 0 {
		t.Fatalf("partial configuration: %v", keys)
	}
}
