package admin_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/std/admin"
	"github.com/argos-io/argos/plugin/std/governance/breaker"
	"github.com/argos-io/argos/plugin/std/governance/ratelimit"
)

type stubReadyPlugin struct {
	ready atomic.Bool
}

func (s *stubReadyPlugin) Ready(context.Context) error {
	if !s.ready.Load() {
		return http.ErrServerClosed
	}
	return nil
}

type breakerAdapter struct {
	b *breaker.Breaker
}

func (a *breakerAdapter) Inspect() any { return a.b.Inspect() }

func TestAdminIntrospectionHealthReadyPprofAndDrain(t *testing.T) {
	t.Parallel()

	cfg := config.NewStore()
	cfg.RegisterSchema(
		config.FieldMeta{Path: "security.api_key", Type: "string", Sensitive: true},
		config.FieldMeta{Path: "telemetry.log_level", Type: "string", Default: "info"},
	)
	cfg.SetDefault("telemetry.log_level", "info")
	cfg.SetOverride("security.api_key", "super-secret-value-12345")

	br := breaker.New(breaker.Policy{MinRequests: 5})
	_ = br.Allow("test.v1.Svc/Op")
	lim := ratelimit.New(ratelimit.Policy{Rate: 50, Burst: 10})
	rp := &stubReadyPlugin{}
	rp.ready.Store(true)

	var application *app.App
	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})

	// Wire App cleanly via factory wrapper that binds App reference before Start
	cat := plugin.NewCatalog()
	_ = cat.Register(&plugin.Descriptor{
		Ref: plugin.Ref{Kind: plugin.KindInterceptor, Name: "breaker_insp"},
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return &breakerAdapter{b: br}, nil
		},
	})

	application = app.New(
		app.WithName("admin-test-app"),
		app.WithVersion("0.2.0"),
		app.WithConfig(cfg),
		app.WithCatalog(cat),
		app.WithEnabledPlugins(plugin.Ref{Kind: plugin.KindInterceptor, Name: "breaker_insp"}),
		app.WithPluginInstance(plugin.Ref{Kind: plugin.Kind("health"), Name: "db"}, rp),
		app.WithDrainTimings(200*time.Millisecond, time.Second),
		app.WithDeregisterHook(func(context.Context) error {
			close(drainStarted)
			<-releaseDrain
			return nil
		}),
	)

	// Recreate admin bound to application, or mount admin as a post-created Server started via Start/Stop:
	admWithApp := admin.NewServer(admin.Options{
		ListenAddr:  "127.0.0.1:0",
		App:         application,
		EnablePprof: true,
		GovernanceProviders: map[string]func() any{
			"ratelimit_custom": lim.Inspect,
		},
	})

	if err := application.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	if err := admWithApp.Start(t.Context()); err != nil {
		t.Fatalf("Admin.Start failed: %v", err)
	}
	defer func() {
		_ = admWithApp.Stop(context.Background())
	}()

	base := "http://" + admWithApp.Addr()
	get := func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// 1. /healthz -> 200
	if st, body := get("/healthz"); st != 200 || !strings.Contains(body, `"ok"`) {
		t.Fatalf("/healthz unexpected: status=%d body=%s", st, body)
	}

	// 2. /readyz -> 200 when ready
	if st, body := get("/readyz"); st != 200 || !strings.Contains(body, `"ready":true`) {
		t.Fatalf("/readyz expected 200 ready:true, got %d %s", st, body)
	}

	// 3. /debug/pprof/goroutine -> 200
	if st, _ := get("/debug/pprof/goroutine"); st != 200 {
		t.Fatalf("/debug/pprof/goroutine expected 200, got %d", st)
	}

	// 4. /introspect/manifest -> JSON Manifest
	if st, body := get("/introspect/manifest"); st != 200 || !strings.Contains(body, "admin-test-app") || !strings.Contains(body, "breaker_insp") {
		t.Fatalf("/introspect/manifest unexpected: %d %s", st, body)
	}

	// 5. /introspect/config -> sensitive value masked
	stCfg, bodyCfg := get("/introspect/config")
	if stCfg != 200 {
		t.Fatalf("/introspect/config status=%d", stCfg)
	}
	if strings.Contains(bodyCfg, "super-secret-value-12345") || !strings.Contains(bodyCfg, "***REDACTED***") {
		t.Fatalf("/introspect/config failed PII masking: %s", bodyCfg)
	}

	// 6. /introspect/governance -> breaker + ratelimit live snapshots
	stGov, bodyGov := get("/introspect/governance")
	if stGov != 200 {
		t.Fatalf("/introspect/governance status=%d", stGov)
	}
	var govMap map[string]any
	if err := json.Unmarshal([]byte(bodyGov), &govMap); err != nil {
		t.Fatalf("invalid governance JSON: %v", err)
	}
	if _, ok := govMap["ratelimit_custom"]; !ok {
		t.Fatalf("missing ratelimit_custom in /introspect/governance: %+v", govMap)
	}
	if _, ok := govMap["interceptor/breaker_insp"]; !ok {
		t.Fatalf("missing interceptor/breaker_insp in /introspect/governance: %+v", govMap)
	}

	// 7. During Shutdown/Drain -> /readyz MUST immediately return 503
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- application.Shutdown(context.Background())
	}()
	<-drainStarted
	if st, body := get("/readyz"); st != 503 || !strings.Contains(body, `"ready":false`) {
		t.Fatalf("/readyz expected 503 during drain, got %d %s", st, body)
	}
	close(releaseDrain)
	if err := <-shutdownDone; err != nil {
		t.Fatalf("App.Shutdown failed: %v", err)
	}
}
