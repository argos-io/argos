package app_test

import (
	"context"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
)

func TestEnabledPluginsIncludesTransitiveDependencies(t *testing.T) {
	t.Parallel()

	refC := plugin.Ref{Kind: plugin.Kind("dep"), Name: "c"}
	refB := plugin.Ref{Kind: plugin.Kind("dep"), Name: "b"}
	refA := plugin.Ref{Kind: plugin.Kind("dep"), Name: "a"}
	refUnused := plugin.Ref{Kind: plugin.Kind("dep"), Name: "unused"}

	cat := plugin.NewCatalog()
	for _, d := range []*plugin.Descriptor{
		{Ref: refC, New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) { return "c", nil }},
		{Ref: refB, DependsOn: []plugin.Ref{refC}, New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) { return "b", nil }},
		{Ref: refA, DependsOn: []plugin.Ref{refB}, New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) { return "a", nil }},
		{Ref: refUnused, New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) { return "unused", nil }},
	} {
		if err := cat.Register(d); err != nil {
			t.Fatal(err)
		}
	}

	a := app.New(
		app.WithCatalog(cat),
		app.WithEnabledPlugins(refA),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	for _, ref := range []plugin.Ref{refA, refB, refC} {
		if _, ok := a.Resolve(ref); !ok {
			t.Fatalf("expected transitive dependency %s to be instantiated", ref)
		}
	}
	if _, ok := a.Resolve(refUnused); ok {
		t.Fatalf("unrelated catalog plugin %s must NOT be instantiated", refUnused)
	}
}

func TestEnabledPluginsMissingDependencyReturnsFailedPrecondition(t *testing.T) {
	t.Parallel()

	refMissing := plugin.Ref{Kind: plugin.Kind("dep"), Name: "missing"}
	refA := plugin.Ref{Kind: plugin.Kind("dep"), Name: "a"}

	cat := plugin.NewCatalog()
	if err := cat.Register(&plugin.Descriptor{
		Ref:       refA,
		DependsOn: []plugin.Ref{refMissing},
		New:       func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) { return "a", nil },
	}); err != nil {
		t.Fatal(err)
	}

	a := app.New(app.WithCatalog(cat), app.WithEnabledPlugins(refA))
	err := a.Start(t.Context())
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected FailedPrecondition for missing dependency, got %v", err)
	}
	ae := errors.From(err)
	if !strings.Contains(ae.Remediation, refMissing.String()) {
		t.Fatalf("expected Remediation naming %s, got %q", refMissing, ae.Remediation)
	}
}

type liveViewPlugin struct {
	startCfg  config.Decoder
	reloadCfg config.Decoder
}

func (p *liveViewPlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p.reloadCfg = cfg
	return nil
}

func TestAppReloadProvidesLiveViewDecoder(t *testing.T) {
	t.Parallel()

	cfg := config.NewStore()
	cfg.RegisterSchema(config.FieldMeta{
		Path:       "custom.p.mode",
		Type:       "string",
		Mutability: config.MutabilityDynamic,
		Default:    "v1",
	})

	p := &liveViewPlugin{}
	ref := plugin.Ref{Kind: plugin.Kind("custom"), Name: "p"}
	a := app.New(
		app.WithConfig(cfg),
		app.WithPluginDescriptors(&plugin.Descriptor{
			Ref: ref,
			New: func(_ context.Context, dec config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
				p.startCfg = dec
				return p, nil
			},
		}),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("custom.p.mode", "v2")
		return nil
	}); err != nil {
		t.Fatalf("Reload 1: %v", err)
	}
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("custom.p.mode", "v3")
		return nil
	}); err != nil {
		t.Fatalf("Reload 2: %v", err)
	}
	if p.startCfg.String("mode", "") != "v3" || p.reloadCfg.String("mode", "") != "v3" {
		t.Fatalf("startCfg=%q reloadCfg=%q, want both v3", p.startCfg.String("mode", ""), p.reloadCfg.String("mode", ""))
	}
}
