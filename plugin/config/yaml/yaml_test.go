package yamlconfig_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	yamlconfig "github.com/argos-io/argos/plugin/config/yaml"
)

type reloadablePlugin struct {
	level atomic.Value
}

func (p *reloadablePlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p.level.Store(cfg.String("level", "unset"))
	return nil
}

func TestYAMLPrecedenceAndStaticDynamicHotReload(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	yamlPath := filepath.Join(tmpDir, "argos.yaml")
	initialYAML := `
server:
  listen: ":8181"
telemetry:
  log_level: "warn"
  level: "warn"
plugins:
  reloader_test:
    level: "warn"
filters:
  server:
    - name: audit
      plugin: interceptor/audit
      priority: 100
      config:
        mode: "strict"
`
	if err := os.WriteFile(yamlPath, []byte(initialYAML), 0644); err != nil {
		t.Fatal(err)
	}

	store := config.NewStore()
	store.RegisterSchema(
		config.FieldMeta{Path: "server.listen", Type: "string", Mutability: config.MutabilityStatic, Default: ":8080"},
		config.FieldMeta{Path: "telemetry.log_level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "plugins.reloader_test.level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "filters.server", Type: "array", Mutability: config.MutabilityDynamic},
		config.FieldMeta{Path: "cli.port", Type: "int", Mutability: config.MutabilityStatic, Default: 9000},
	)
	store.SetDefault("server.listen", ":8080")
	store.SetDefault("telemetry.log_level", "info")
	store.SetDefault("cli.port", 9000)

	// Precedence: Defaults (:8080) < YAML (:8181) < Env < CLI --set < Code Override
	if err := store.LoadFile(yamlconfig.Parser{}, yamlPath); err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	store.LoadEnv("ARGOS", []string{"ARGOS_SERVER_LISTEN=:8282", "ARGOS_CLI_PORT=9100"})
	if _, err := store.LoadFlags([]string{"--set", "cli.port=9200"}); err != nil {
		t.Fatalf("LoadFlags failed: %v", err)
	}

	if v, src, ok := store.LookupSource("server.listen"); !ok || v != ":8282" || src != config.SourceEnv {
		t.Fatalf("expected Env override for server.listen, got v=%v src=%v ok=%v", v, src, ok)
	}
	if _, src, ok := store.LookupSource("cli.port"); !ok || store.Sub("").Int("cli.port", 0) != 9200 || src != config.SourceFlag {
		t.Fatalf("expected Flag override for cli.port, got int=%d src=%v ok=%v", store.Sub("").Int("cli.port", 0), src, ok)
	}

	// Build a clean store specifically testing YAML hot-reload via App.Reload
	hotStore := config.NewStore()
	hotStore.RegisterSchema(
		config.FieldMeta{Path: "server.listen", Type: "string", Mutability: config.MutabilityStatic, Default: ":8080"},
		config.FieldMeta{Path: "telemetry.log_level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "telemetry.level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "plugins.reloader_test.level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
		config.FieldMeta{Path: "filters.server", Type: "array", Mutability: config.MutabilityDynamic},
	)
	hotStore.SetDefault("server.listen", ":8080")
	hotStore.SetDefault("telemetry.log_level", "info")
	if err := hotStore.LoadFile(yamlconfig.Parser{}, yamlPath); err != nil {
		t.Fatal(err)
	}

	rp := &reloadablePlugin{}
	rp.level.Store("init")

	cat := plugin.NewCatalog()
	_ = cat.Register(&plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.Kind("telemetry"), Name: "yaml_test"},
		ConfigPrefix: "telemetry",
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return rp, nil
		},
	})
	_ = cat.Register(&plugin.Descriptor{
		Ref: plugin.Ref{Kind: plugin.KindInterceptor, Name: "audit"},
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return factoryStub{}, nil
		},
	})

	a := app.New(
		app.WithConfig(hotStore),
		app.WithCatalog(cat),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	defer a.Shutdown(context.Background())

	// 1. Dynamic YAML change succeeds cleanly and notifies Reloader + filters
	updatedDynamic := `
server:
  listen: ":8181"
telemetry:
  log_level: "debug"
  level: "debug"
filters:
  server:
    - name: audit
      plugin: interceptor/audit
      priority: 100
      config:
        mode: "permissive"
`
	if err := os.WriteFile(yamlPath, []byte(updatedDynamic), 0644); err != nil {
		t.Fatal(err)
	}
	if err := yamlconfig.ReloadFile(t.Context(), a, yamlPath); err != nil {
		t.Fatalf("dynamic YAML ReloadFile failed: %v", err)
	}
	if got, _ := a.Config().Get("telemetry.log_level"); got != "debug" {
		t.Fatalf("expected telemetry.log_level reloaded to debug, got %v", got)
	}
	if got := rp.level.Load(); got != "debug" {
		t.Fatalf("expected plugin.Reloader notified with debug, got %v", got)
	}

	// 2. Static YAML change is REJECTED with CodeFailedPrecondition leaving live config untouched
	updatedStatic := `
server:
  listen: ":9999"
telemetry:
  log_level: "error"
  level: "error"
`
	if err := os.WriteFile(yamlPath, []byte(updatedStatic), 0644); err != nil {
		t.Fatal(err)
	}
	err := yamlconfig.ReloadFile(t.Context(), a, yamlPath)
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on static field change, got %v", err)
	}
	if got, _ := a.Config().Get("server.listen"); got != ":8181" {
		t.Fatalf("static field server.listen changed unexpectedly: %v", got)
	}
	if got, _ := a.Config().Get("telemetry.log_level"); got != "debug" {
		t.Fatalf("rejected reload should keep dynamic field untouched at debug, got %v", got)
	}
}

type factoryStub struct{}

func (factoryStub) NewFilter(context.Context, config.Decoder) (pipeline.Interceptor, error) {
	return pipeline.HookFilter{
		Before: func(ctx context.Context, _ *message.Envelope) (context.Context, error) { return ctx, nil },
	}, nil
}
