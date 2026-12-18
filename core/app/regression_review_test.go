package app_test

import (
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
)

func TestRejectedReloadPreservesActiveFilter(t *testing.T) {
	t.Parallel()
	cfg := config.NewStore()
	srv := server.New()
	var trace []string
	set := func(s *config.Store, tag string) {
		s.SetOverride("filters.server", []map[string]any{{"name": "rel", "plugin": "interceptor/reloadable", "config": map[string]any{"tag": tag}}})
	}
	set(cfg, "v1")
	a := app.New(app.WithConfig(cfg), app.WithServers(srv), app.WithPluginInstance(plugin.Ref{Kind: plugin.KindInterceptor, Name: "reloadable"}, &reloadFactoryPlugin{trace: &trace}))
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(t.Context())
	f := srv.FilterChain().Specs()[0].Interceptor.(*reloadableFilter)
	if f.prefix != "v1" {
		t.Fatal(f.prefix)
	}
	err := a.Reload(t.Context(), func(s *config.Store) error {
		set(s, "v2")
		s.SetOverride("filters.packet", []map[string]any{{"name": "broken", "plugin": "interceptor/notfound"}})
		return nil
	})
	if err == nil || f.prefix != "v1" || srv.FilterChain().Specs()[0].Interceptor != f {
		t.Fatalf("reload=%v live=%s store=%v", err, f.prefix, cfg.Explain())
	}
}
