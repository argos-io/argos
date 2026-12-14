package app_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
)

type lifecyclePlugin struct {
	name     string
	events   *[]string
	mu       *sync.Mutex
	reloaded string
}

func (p *lifecyclePlugin) Start(context.Context) error {
	p.mu.Lock()
	*p.events = append(*p.events, "start:"+p.name)
	p.mu.Unlock()
	return nil
}

func (p *lifecyclePlugin) Ready(context.Context) error { return nil }

func (p *lifecyclePlugin) Reload(_ context.Context, cfg config.Decoder) error {
	p.reloaded = cfg.String("level", "unchanged")
	return nil
}

func (p *lifecyclePlugin) Stop(context.Context) error {
	p.mu.Lock()
	*p.events = append(*p.events, "stop:"+p.name)
	p.mu.Unlock()
	return nil
}

func (p *lifecyclePlugin) Inspect() any {
	return map[string]string{"name": p.name, "reloaded": p.reloaded}
}

type fakeTelemetry struct {
	telemetry.Provider
	events *[]string
	mu     *sync.Mutex
}

func (f *fakeTelemetry) Flush(context.Context) error {
	f.mu.Lock()
	*f.events = append(*f.events, "flush:telemetry")
	f.mu.Unlock()
	return nil
}

func (f *fakeTelemetry) Shutdown(context.Context) error {
	f.mu.Lock()
	*f.events = append(*f.events, "shutdown:telemetry")
	f.mu.Unlock()
	return nil
}

func TestAppLifecycleGracefulShutdownSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var events []string

		refA := plugin.Ref{Kind: plugin.KindConfigSource, Name: "a"}
		refB := plugin.Ref{Kind: plugin.KindTelemetry, Name: "b"}
		refC := plugin.Ref{Kind: plugin.KindTransport, Name: "c"}

		pA := &lifecyclePlugin{name: "a", events: &events, mu: &mu}
		pB := &lifecyclePlugin{name: "b", events: &events, mu: &mu}
		pC := &lifecyclePlugin{name: "c", events: &events, mu: &mu}

		cfg := config.NewStore()
		cfg.RegisterSchema(
			config.FieldMeta{Path: "telemetry.b.level", Type: "string", Mutability: config.MutabilityDynamic, Default: "info"},
			config.FieldMeta{Path: "transport.c.port", Type: "integer", Mutability: config.MutabilityStatic, Default: 8080},
		)

		srv := server.New()
		_ = server.RegisterTypedUnary(srv, &contract.Operation{Service: "demo.Svc", Name: "Ping"}, func(_ context.Context, req *struct{}) (*struct{}, error) {
			return req, nil
		})

		a := app.New(
			app.WithName("synctest-app"),
			app.WithConfig(cfg),
			app.WithServers(srv),
			app.WithPluginInstance(refC, pC, refB),
			app.WithPluginInstance(refB, pB, refA),
			app.WithPluginInstance(refA, pA),
			app.WithTelemetry(&fakeTelemetry{Provider: telemetry.NoopProvider(nil), events: &events, mu: &mu}),
			app.WithDeregisterHook(func(context.Context) error {
				mu.Lock()
				events = append(events, "deregister")
				mu.Unlock()
				return nil
			}),
			app.WithDrainTimings(150*time.Millisecond, 500*time.Millisecond),
		)

		if err := a.Start(t.Context()); err != nil {
			t.Fatalf("App.Start failed: %v", err)
		}
		if !a.Ready() {
			t.Fatalf("expected App.Ready() == true")
		}

		// Reload dynamic field succeeds and reaches Reloader plugin.
		if err := a.Reload(t.Context(), func(draft *config.Store) error {
			draft.SetOverride("telemetry.b.level", "debug")
			return nil
		}); err != nil {
			t.Fatalf("App.Reload dynamic failed: %v", err)
		}
		if pB.reloaded != "debug" {
			t.Fatalf("expected pB reloaded=debug, got %q", pB.reloaded)
		}

		// Reload static field fails cleanly.
		err := a.Reload(t.Context(), func(draft *config.Store) error {
			draft.SetOverride("transport.c.port", 9090)
			return nil
		})
		if errors.CodeOf(err) != errors.CodeFailedPrecondition {
			t.Fatalf("expected CodeFailedPrecondition on static reload, got %v", err)
		}

		// Shutdown advances PreDrainWait in virtual synctest time instantly and stops in reverse DAG order.
		startTime := time.Now()
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatalf("App.Shutdown failed: %v", err)
		}
		if elapsed := time.Since(startTime); elapsed < 150*time.Millisecond {
			t.Fatalf("expected PreDrainWait >= 150ms, elapsed=%v", elapsed)
		}
		if a.Ready() {
			t.Fatalf("expected App.Ready() == false after Shutdown")
		}

		want := []string{
			"start:a", "start:b", "start:c",
			"deregister",
			"stop:c", "stop:b", "stop:a",
			"flush:telemetry", "shutdown:telemetry",
		}
		if !slices.Equal(events, want) {
			t.Fatalf("unexpected lifecycle order:\n got:  %v\n want: %v", events, want)
		}

		manifest := a.Inspect()
		if manifest.Contracts == nil || len(manifest.Contracts.Services) != 1 {
			t.Fatalf("expected contract service in Manifest, got %+v", manifest.Contracts)
		}
	})
}

func TestMultipleAppsParallelIsolation(t *testing.T) {
	t.Parallel()

	for i := range 8 {
		idx := i
		t.Run("AppInstance", func(t *testing.T) {
			t.Parallel()
			srv := server.New()
			err := server.RegisterTypedUnary(srv, &contract.Operation{
				Service: "iso.Echo",
				Name:    "Say",
			}, func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
				return req, nil
			})
			if err != nil {
				t.Fatalf("register failed: %v", err)
			}
			cfg := config.NewStore()
			cfg.SetDefault("instance.id", idx)
			a := app.New(app.WithName("app-iso"), app.WithConfig(cfg), app.WithServers(srv))
			if err := a.Start(t.Context()); err != nil {
				t.Fatalf("start %d failed: %v", idx, err)
			}
			if got, _ := a.Config().Get("instance.id"); got != idx {
				t.Fatalf("app %d state leaked: got %v", idx, got)
			}
			if err := a.Shutdown(t.Context()); err != nil {
				t.Fatalf("shutdown %d failed: %v", idx, err)
			}
		})
	}
}
