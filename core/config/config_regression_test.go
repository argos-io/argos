package config_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

func TestSchemaLessCoercionIsConservative(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	if _, err := s.LoadFlags([]string{
		"--set", "x.max_attempts=1",
		"--set", "x.zero=0",
		"--set", "x.neg=-7",
		"--set", "x.code=007",
		"--set", "x.short_true=t",
		"--set", "x.on=TRUE",
		"--set", "x.off=False",
		"--set", "x.plus=+1",
	}); err != nil {
		t.Fatalf("LoadFlags: %v", err)
	}
	want := map[string]any{
		"x.max_attempts": int64(1),
		"x.zero":         int64(0),
		"x.neg":          int64(-7),
		"x.code":         "007",
		"x.short_true":   "t",
		"x.on":           true,
		"x.off":          false,
		"x.plus":         "+1",
	}
	for path, w := range want {
		got, ok := s.Get(path)
		if !ok || got != w {
			t.Errorf("%s: got %#v (%v), want %#v", path, got, ok, w)
		}
	}

	d := s.Sub("x")
	if got := d.Int("max_attempts", 3); got != 1 {
		t.Errorf("Int(max_attempts) = %d, want 1", got)
	}
	if got := d.Int("code", 0); got != 7 {
		t.Errorf("Int(code) on string \"007\" = %d, want 7", got)
	}
	if got := d.Bool("max_attempts", false); !got {
		t.Errorf("Bool on numeric 1 should be true")
	}
	if got := d.Bool("zero", true); got {
		t.Errorf("Bool on numeric 0 should be false")
	}
	if got := d.Bool("neg", true); !got {
		t.Errorf("Bool on non-0/1 number should return default")
	}
	if got := d.Bool("short_true", false); !got {
		t.Errorf("Bool on string \"t\" should be true")
	}

	// Schema-typed paths still use strict typed coercion.
	typed := config.NewStore()
	typed.RegisterSchema(
		config.FieldMeta{Path: "a.enabled", Type: "boolean"},
		config.FieldMeta{Path: "a.code", Type: "integer"},
		config.FieldMeta{Path: "a.name", Type: "string"},
	)
	if _, err := typed.LoadFlags([]string{"--set", "a.enabled=1", "--set", "a.code=007", "--set", "a.name=123"}); err != nil {
		t.Fatalf("LoadFlags: %v", err)
	}
	if v, _ := typed.Get("a.enabled"); v != true {
		t.Errorf("schema boolean: got %#v", v)
	}
	if v, _ := typed.Get("a.code"); v != int64(7) {
		t.Errorf("schema integer: got %#v", v)
	}
	if v, _ := typed.Get("a.name"); v != "123" {
		t.Errorf("schema string: got %#v", v)
	}

	// Decode into int fields still works for canonical numeric strings.
	var cfg struct {
		MaxAttempts int `json:"max_attempts"`
	}
	if err := d.Decode(&cfg); err != nil || cfg.MaxAttempts != 1 {
		t.Fatalf("Decode: %+v err=%v", cfg, err)
	}
}

func TestStoreReloadIsSerialized(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.RegisterSchema(config.FieldMeta{Path: "counter", Type: "object", Mutability: config.MutabilityDynamic})

	const n = 32
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			err := s.Reload(context.Background(), func(draft *config.Store) error {
				draft.SetOverride(fmt.Sprintf("counter.k%02d", i), i)
				return nil
			}, nil)
			if err != nil {
				t.Errorf("reload %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	// Without serialization, concurrent Clone->commit cycles drop each other's updates.
	if got := len(s.Sub("counter").Keys()); got != n {
		t.Fatalf("expected %d committed keys after concurrent reloads, got %d", n, got)
	}
}

func TestStoreReloadStaticGuardUsesLiveSchema(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	s.RegisterSchema(config.FieldMeta{Path: "server.listen", Type: "string", Mutability: config.MutabilityStatic, Default: ":8080"})

	err := s.Reload(context.Background(), func(draft *config.Store) error {
		// Attempt to relax mutability on the draft to sneak a static change through.
		draft.RegisterSchema(config.FieldMeta{Path: "server.listen", Type: "string", Mutability: config.MutabilityDynamic})
		draft.SetOverride("server.listen", ":9090")
		return nil
	}, nil)
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
	if v, _ := s.Get("server.listen"); v != ":8080" {
		t.Fatalf("static field changed to %v", v)
	}
}

func TestDecodeMergesIndexedOverridesIntoList(t *testing.T) {
	t.Parallel()

	s := config.NewStore()
	if err := s.LoadBytes(fakeYAMLParser{data: map[string]any{
		"filters": map[string]any{
			"server": []any{
				map[string]any{"name": "authn", "priority": 10},
				map[string]any{"name": "ratelimit", "priority": 20},
			},
		},
	}}, nil, "test.yaml"); err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if _, err := s.LoadFlags([]string{
		"--set", "filters.server.0.name=authz",
		"--set", "filters.server.1.priority=25",
		"--set", "filters.server.2.name=audit",
	}); err != nil {
		t.Fatalf("LoadFlags: %v", err)
	}

	type rule struct {
		Name     string `json:"name"`
		Priority int    `json:"priority"`
	}
	var cfg struct {
		Filters struct {
			Server []rule `json:"server"`
		} `json:"filters"`
	}
	if err := s.Decode(&cfg); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := []rule{{"authz", 10}, {"ratelimit", 25}, {"audit", 0}}
	if fmt.Sprint(cfg.Filters.Server) != fmt.Sprint(want) {
		t.Fatalf("got %+v, want %+v", cfg.Filters.Server, want)
	}

	// Scoped decoder pointing at the list itself.
	var rules []rule
	if err := s.Sub("filters.server").Decode(&rules); err != nil {
		t.Fatalf("Sub Decode: %v", err)
	}
	if fmt.Sprint(rules) != fmt.Sprint(want) {
		t.Fatalf("scoped got %+v, want %+v", rules, want)
	}

	// Decode must not mutate the stored YAML list.
	raw, _ := s.Get("filters.server")
	if first := raw.([]any)[0].(map[string]any)["name"]; first != "authn" {
		t.Fatalf("Decode mutated stored list: %v", first)
	}

	// Lower-precedence indexed keys lose to a higher-precedence list.
	p := config.NewStore()
	if _, err := p.LoadFlags([]string{"--set", "items.0.name=flag"}); err != nil {
		t.Fatalf("LoadFlags: %v", err)
	}
	p.SetOverride("items", []any{map[string]any{"name": "override"}})
	var pc struct {
		Items []rule `json:"items"`
	}
	if err := p.Decode(&pc); err != nil || len(pc.Items) != 1 || pc.Items[0].Name != "override" {
		t.Fatalf("precedence: %+v err=%v", pc, err)
	}

	// Huge indexes are rejected instead of allocating.
	h := config.NewStore()
	h.SetDefault("items", []any{})
	h.SetOverride("items.999999999.name", "x")
	if err := h.Decode(&pc); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for huge index, got %v", err)
	}
}
