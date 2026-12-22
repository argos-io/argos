package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/admin"
	"github.com/argos-io/argos/plugin/governance/breaker"
	"github.com/argos-io/argos/plugin/governance/ratelimit"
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

type failingReadyPlugin struct {
	ready atomic.Bool
	err   error
}

func (f *failingReadyPlugin) Ready(context.Context) error {
	if f.ready.Load() {
		return nil
	}
	return f.err
}

func TestAdminReadyzSanitizationUnixSocketDoubleStartAndStopError(t *testing.T) {
	t.Parallel()

	// 1. /readyz must not leak raw internal error causes or connection strings.
	canonPlugin := &failingReadyPlugin{
		err: argoserr.Wrap(argoserr.CodeUnavailable, "db pool unreachable",
			fmt.Errorf("dial tcp postgres://admin:topsecret_pw@10.0.0.9:5432/prod: connection refused")),
	}
	canonPlugin.ready.Store(true)
	rawPlugin := &failingReadyPlugin{
		err: fmt.Errorf("redis://:s3cr3t_redis@10.0.0.10:6379: i/o timeout"),
	}
	rawPlugin.ready.Store(true)
	application := app.New(
		app.WithName("admin-sanitize-app"),
		app.WithPluginInstance(plugin.Ref{Kind: plugin.Kind("health"), Name: "pg"}, canonPlugin),
		app.WithPluginInstance(plugin.Ref{Kind: plugin.Kind("health"), Name: "cache"}, rawPlugin),
	)
	if err := application.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	defer func() { _ = application.Shutdown(context.Background()) }()
	canonPlugin.ready.Store(false)
	rawPlugin.ready.Store(false)

	// 2. Listen over Unix Domain Socket ("unix:///path/to.sock") without spurious non-loopback warning.
	sockPath := filepath.Join(t.TempDir(), "admin.sock")
	var warnBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&warnBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	adm := admin.NewServer(admin.Options{
		ListenAddr: "unix://" + sockPath,
		App:        application,
		Logger:     logger,
	})
	if err := adm.Start(t.Context()); err != nil {
		t.Fatalf("Admin.Start(unix): %v", err)
	}
	defer func() { _ = adm.Stop(context.Background()) }()

	if warnBuf.Len() != 0 {
		t.Fatalf("did not expect non-loopback warning for unix socket, got %q", warnBuf.String())
	}

	// 3. Double Start while running must fail with CodeFailedPrecondition.
	if err := adm.Start(t.Context()); argoserr.CodeOf(err) != argoserr.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on double Start, got %v", err)
	}

	udsClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
			},
		},
	}
	defer udsClient.CloseIdleConnections()

	resp, err := udsClient.Get("http://unix/readyz")
	if err != nil {
		t.Fatalf("GET /readyz over UDS: %v", err)
	}
	rawBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	body := string(rawBody)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 from /readyz, got %d body=%s", resp.StatusCode, body)
	}
	for _, secret := range []string{"topsecret_pw", "postgres://", "db pool unreachable", "s3cr3t_redis", "redis://"} {
		if strings.Contains(body, secret) {
			t.Fatalf("internal secret/cause %q leaked in /readyz response: %s", secret, body)
		}
	}
	var readyOut app.ReadyStatus
	if err := json.Unmarshal(rawBody, &readyOut); err != nil {
		t.Fatalf("invalid /readyz JSON: %v", err)
	}
	if readyOut.Plugins["health/pg"] != "not ready: unavailable" {
		t.Fatalf("expected canonical code summary for health/pg, got %q", readyOut.Plugins["health/pg"])
	}
	if readyOut.Plugins["health/cache"] != "not ready" {
		t.Fatalf("expected generic 'not ready' for raw error plugin, got %q", readyOut.Plugins["health/cache"])
	}

	// Stop clears Addr() cleanly; WithNetwork("unix") option also works.
	if err := adm.Stop(t.Context()); err != nil {
		t.Fatalf("Admin.Stop(unix): %v", err)
	}
	if got := adm.Addr(); got != "" {
		t.Fatalf("expected empty Addr() after Stop, got %q", got)
	}

	// 4. Verify WithNetwork("unix") and canonical *errors.Error wrapping when Stop times out with active request.
	sockPath2 := filepath.Join(t.TempDir(), "admin2.sock")
	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	adm2 := admin.NewServer(admin.Options{
		ListenAddr: sockPath2,
		Auth: func(*http.Request) error {
			close(inHandler)
			<-releaseHandler
			return nil
		},
	}, admin.WithNetwork("unix"))
	if err := adm2.Start(t.Context()); err != nil {
		t.Fatalf("Admin2.Start(WithNetwork unix): %v", err)
	}
	udsClient2 := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sockPath2)
			},
		},
	}
	defer udsClient2.CloseIdleConnections()
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		r, e := udsClient2.Get("http://unix/introspect/config")
		if e == nil {
			_ = r.Body.Close()
		}
	}()
	<-inHandler

	expiredCtx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Millisecond))
	cancel()
	stopErr := adm2.Stop(expiredCtx)
	close(releaseHandler)
	<-reqDone

	var canonErr *argoserr.Error
	if stopErr == nil || !strings.Contains(stopErr.Error(), "shutdown") {
		t.Fatalf("expected shutdown error from Stop(expiredCtx), got %v", stopErr)
	}
	if _, ok := stopErr.(*argoserr.Error); !ok {
		t.Fatalf("expected canonical *errors.Error from Stop, got %T (%v)", stopErr, canonErr)
	}
	if adm2.Addr() != "" {
		t.Fatalf("expected Addr() cleared after Stop, got %q", adm2.Addr())
	}
}

func TestAdminDescriptor(t *testing.T) {
	t.Parallel()

	desc := admin.Descriptor()
	if desc.Ref.Kind != plugin.KindAdmin || desc.Ref.Name != "admin" {
		t.Fatalf("unexpected admin Descriptor Ref: %+v", desc.Ref)
	}
	inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
		"listen_addr":  "127.0.0.1:0",
		"enable_pprof": false,
	}), nil)
	if err != nil {
		t.Fatalf("admin Descriptor.New failed: %v", err)
	}
	srv, ok := inst.(*admin.Server)
	if !ok {
		t.Fatalf("expected *admin.Server, got %T", inst)
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := srv.Stop(t.Context()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}

