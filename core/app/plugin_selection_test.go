package app_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/plugin"
)

type starterCounter struct {
	started atomic.Bool
}

func (s *starterCounter) Start(context.Context) error {
	s.started.Store(true)
	return nil
}

func TestWithPluginInstanceDoesNotDisableRemainingCatalogPlugins(t *testing.T) {
	t.Parallel()

	refA := plugin.Ref{Kind: plugin.KindRegistry, Name: "cat-a"}
	refB := plugin.Ref{Kind: plugin.KindRegistry, Name: "cat-b"}
	refExtra := plugin.Ref{Kind: plugin.KindSecurity, Name: "prebound-extra"}

	catA := &starterCounter{}
	catBDefault := &starterCounter{}
	catBOverride := &starterCounter{}
	extraInst := &starterCounter{}

	cat := plugin.NewCatalog()
	if err := cat.Register(&plugin.Descriptor{
		Ref:     refA,
		Version: "1.0.0",
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return catA, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := cat.Register(&plugin.Descriptor{
		Ref:     refB,
		Version: "2.0.0",
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return catBDefault, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	application := app.New(
		app.WithCatalog(cat),
		app.WithPluginInstance(refB, catBOverride),
		app.WithPluginInstance(refExtra, extraInst, refA),
	)
	if err := application.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	defer application.Shutdown(t.Context())

	if !catA.started.Load() {
		t.Fatal("expected unmentioned Catalog plugin cat-a to start when WithEnabledPlugins was not called")
	}
	if catBDefault.started.Load() || !catBOverride.started.Load() {
		t.Fatalf("expected prebound override for cat-b to run instead of catalog factory (default=%v override=%v)",
			catBDefault.started.Load(), catBOverride.started.Load())
	}
	if !extraInst.started.Load() {
		t.Fatal("expected prebound extra plugin to start")
	}
}
