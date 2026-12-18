package app_test

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/core/transport"
)

// eventLog is a concurrency-safe ordered event recorder.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func (l *eventLog) count(e string) int {
	n := 0
	for _, got := range l.snapshot() {
		if got == e {
			n++
		}
	}
	return n
}

type scriptedPlugin struct {
	name     string
	log      *eventLog
	startErr error
	readyErr error
	readyFn  func()
}

func (p *scriptedPlugin) Start(context.Context) error {
	if p.startErr != nil {
		p.log.add("start-fail:" + p.name)
		return p.startErr
	}
	p.log.add("start:" + p.name)
	return nil
}

func (p *scriptedPlugin) Ready(context.Context) error {
	if p.readyFn != nil {
		p.readyFn()
	}
	return p.readyErr
}

func (p *scriptedPlugin) Stop(context.Context) error {
	p.log.add("stop:" + p.name)
	return nil
}

type countingTelemetry struct {
	telemetry.Provider
	log *eventLog
}

func (c *countingTelemetry) Flush(context.Context) error {
	c.log.add("flush:telemetry")
	return nil
}

func (c *countingTelemetry) Shutdown(context.Context) error {
	c.log.add("shutdown:telemetry")
	return nil
}

func TestAppConcurrentStartAndIdempotentShutdown(t *testing.T) {
	t.Parallel()

	log := &eventLog{}
	ref := plugin.Ref{Kind: plugin.KindTransport, Name: "p"}
	a := app.New(
		app.WithPluginInstance(ref, &scriptedPlugin{name: "p", log: log}),
		app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
	)

	const n = 16
	var ok, precondition atomic.Int32
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			err := a.Start(t.Context())
			switch {
			case err == nil:
				ok.Add(1)
			case errors.CodeOf(err) == errors.CodeFailedPrecondition:
				precondition.Add(1)
			default:
				t.Errorf("unexpected Start error: %v", err)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 1 || precondition.Load() != n-1 {
		t.Fatalf("expected exactly one successful Start, got ok=%d precondition=%d", ok.Load(), precondition.Load())
	}
	if got := log.count("start:p"); got != 1 {
		t.Fatalf("plugin started %d times, want 1", got)
	}

	for range 3 {
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	want := []string{"start:p", "stop:p", "flush:telemetry", "shutdown:telemetry"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("repeated Shutdown must be a no-op:\n got:  %v\n want: %v", got, want)
	}
	if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("Start after Shutdown: want FailedPrecondition, got %v", err)
	}
	if err := a.Reload(t.Context(), nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("Reload after Shutdown: want FailedPrecondition, got %v", err)
	}
}

func TestAppShutdownBeforeStartIsNoop(t *testing.T) {
	t.Parallel()

	log := &eventLog{}
	a := app.New(
		app.WithPluginInstance(plugin.Ref{Kind: plugin.KindTransport, Name: "p"}, &scriptedPlugin{name: "p", log: log}),
		app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
		app.WithDeregisterHook(func(context.Context) error { log.add("deregister"); return nil }),
	)
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := log.snapshot(); len(got) != 0 {
		t.Fatalf("Shutdown of a never-started App must do nothing, got %v", got)
	}
	// The App is still startable afterwards.
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start after no-op Shutdown: %v", err)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestAppStartRollbackStopsFailedPluginOnce(t *testing.T) {
	t.Parallel()

	log := &eventLog{}
	refA := plugin.Ref{Kind: plugin.KindConfigSource, Name: "a"}
	refB := plugin.Ref{Kind: plugin.KindTransport, Name: "b"}
	a := app.New(
		app.WithPluginInstance(refA, &scriptedPlugin{name: "a", log: log}),
		app.WithPluginInstance(refB, &scriptedPlugin{name: "b", log: log, startErr: errors.New(errors.CodeInternal, "boom")}, refA),
		app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
	)
	if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected Internal start failure, got %v", err)
	}
	want := []string{"start:a", "start-fail:b", "stop:b", "stop:a"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("rollback order:\n got:  %v\n want: %v", got, want)
	}
	if m := a.Inspect(); len(m.Plugins) != 0 {
		t.Fatalf("rollback must clear plugin order, got %+v", m.Plugins)
	}
	if _, ok := a.Resolve(refA); ok {
		t.Fatal("rollback must clear instances")
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("Shutdown after failed Start must not stop plugins again: %v", got)
	}
}

func TestAppReadinessFailureTearsDownExactlyOnce(t *testing.T) {
	t.Parallel()

	log := &eventLog{}
	a := app.New(
		app.WithPluginInstance(plugin.Ref{Kind: plugin.KindTransport, Name: "p"},
			&scriptedPlugin{name: "p", log: log, readyErr: errors.New(errors.CodeUnavailable, "warming up")}),
		app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
		app.WithDeregisterHook(func(context.Context) error { log.add("deregister"); return nil }),
	)
	if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("expected Unavailable, got %v", err)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	want := []string{"start:p", "stop:p", "flush:telemetry", "shutdown:telemetry"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("readiness failure teardown:\n got:  %v\n want: %v", got, want)
	}
	if a.Ready() {
		t.Fatal("App must not be ready")
	}
	if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("Start after torn-down Start: want FailedPrecondition, got %v", err)
	}
}

// scriptedTransport is a ServerTransport whose Serve either fails, blocks until release is
// closed (ignoring ctx, to simulate a stuck transport), or serves until ctx is cancelled.
type scriptedTransport struct {
	serveErr error
	release  chan struct{}
}

func (s *scriptedTransport) Serve(ctx context.Context, _ func(context.Context, transport.ByteStream)) error {
	if s.release != nil {
		<-s.release
		return s.serveErr
	}
	if s.serveErr != nil {
		return s.serveErr
	}
	<-ctx.Done()
	return nil
}

func (s *scriptedTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "no packet streams")
}

func (s *scriptedTransport) Addr() string                { return "scripted" }
func (s *scriptedTransport) Close(context.Context) error { return nil }

type syncWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestAppServeFailureBeforeReadinessFailsStart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		log := &eventLog{}
		srv := server.New(server.WithTransports(&scriptedTransport{serveErr: errors.New(errors.CodeInternal, "bind: address in use")}))
		a := app.New(
			app.WithServers(srv),
			// Ready waits until the Serve goroutines have settled, making the failure ordering deterministic.
			app.WithPluginInstance(plugin.Ref{Kind: plugin.KindTransport, Name: "p"},
				&scriptedPlugin{name: "p", log: log, readyFn: synctest.Wait}),
			app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
			app.WithDeregisterHook(func(context.Context) error { log.add("deregister"); return nil }),
		)
		err := a.Start(t.Context())
		if errors.CodeOf(err) != errors.CodeUnavailable || !strings.Contains(err.Error(), "address in use") {
			t.Fatalf("expected Unavailable wrapping the Serve error, got %v", err)
		}
		if a.Ready() {
			t.Fatal("App must not be ready")
		}
		want := []string{"start:p", "stop:p", "flush:telemetry", "shutdown:telemetry"}
		if got := log.snapshot(); !slices.Equal(got, want) {
			t.Fatalf("teardown after Serve failure:\n got:  %v\n want: %v", got, want)
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	})
}

func TestAppServeFailureAfterReadinessMarksNotReadyAndLogs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		srv := server.New(server.WithTransports(&scriptedTransport{
			serveErr: errors.New(errors.CodeInternal, "listener crashed"),
			release:  release,
		}))
		out := &syncWriter{}
		a := app.New(
			app.WithServers(srv),
			app.WithTelemetry(telemetry.NoopProvider(slog.New(slog.NewTextHandler(out, nil)))),
		)
		if err := a.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if !a.Ready() {
			t.Fatal("expected ready after Start")
		}
		close(release)
		synctest.Wait()
		if a.Ready() {
			t.Fatal("Serve failure after Start must mark the App not ready")
		}
		if logs := out.String(); !strings.Contains(logs, "listener crashed") {
			t.Fatalf("expected Serve failure to be logged, got %q", logs)
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	})
}

func TestAppShutdownServeWaitHonorsDrainBudget(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		log := &eventLog{}
		release := make(chan struct{})
		srv := server.New(server.WithTransports(&scriptedTransport{release: release}))
		a := app.New(
			app.WithServers(srv),
			app.WithPluginInstance(plugin.Ref{Kind: plugin.KindTransport, Name: "p"}, &scriptedPlugin{name: "p", log: log}),
			app.WithTelemetry(&countingTelemetry{Provider: telemetry.NoopProvider(nil), log: log}),
			app.WithDrainTimings(0, 100*time.Millisecond),
		)
		if err := a.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		synctest.Wait() // transport Serve is now blocked (stuck) inside the server

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		begin := time.Now()
		err := a.Shutdown(ctx)
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected DeadlineExceeded from a stuck server, got %v", err)
		}
		if elapsed := time.Since(begin); elapsed != 100*time.Millisecond {
			t.Fatalf("Shutdown should return when the shared drain budget expires (100ms), took %v", elapsed)
		}
		want := []string{"start:p", "stop:p", "flush:telemetry", "shutdown:telemetry"}
		if got := log.snapshot(); !slices.Equal(got, want) {
			t.Fatalf("plugin Stop and telemetry flush must still run:\n got:  %v\n want: %v", got, want)
		}

		close(release)
		synctest.Wait()
	})
}

type explodingFactory struct{ t *testing.T }

func (e explodingFactory) desc(ref plugin.Ref) *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:     ref,
		Version: "1.2.3",
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			e.t.Errorf("catalog factory for %s must not run when a prebound instance exists", ref)
			return nil, errors.New(errors.CodeInternal, "unexpected")
		},
	}
}

func TestAppPluginOptionsAreOrderIndependent(t *testing.T) {
	t.Parallel()

	log := &eventLog{}
	refInst := plugin.Ref{Kind: plugin.KindTransport, Name: "inst"}
	refCat := plugin.Ref{Kind: plugin.KindConfigSource, Name: "cat"}
	refOverride := plugin.Ref{Kind: plugin.KindTelemetry, Name: "override"}

	cat := plugin.NewCatalog()
	if err := cat.Register(&plugin.Descriptor{
		Ref: refCat,
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return &scriptedPlugin{name: "cat", log: log}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := cat.Register(explodingFactory{t}.desc(refOverride)); err != nil {
		t.Fatal(err)
	}

	instPlugin := &scriptedPlugin{name: "inst", log: log}
	overridePlugin := &scriptedPlugin{name: "override", log: log}
	a := app.New(
		// Instance options BEFORE WithCatalog must survive.
		app.WithPluginInstance(refInst, instPlugin),
		app.WithPluginInstance(refOverride, overridePlugin),
		app.WithCatalog(cat),
		app.WithEnabledPlugins(refCat),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	if got, ok := a.Resolve(refInst); !ok || got != instPlugin {
		t.Fatalf("instance registered before WithCatalog was dropped: %v %v", got, ok)
	}
	if got, ok := a.Resolve(refOverride); !ok || got != overridePlugin {
		t.Fatalf("prebound instance must take precedence over catalog descriptor: %v %v", got, ok)
	}
	if _, ok := a.Resolve(refCat); !ok {
		t.Fatal("catalog plugin missing")
	}
	for _, pm := range a.Inspect().Plugins {
		if pm.Ref == refOverride && pm.Version != "1.2.3" {
			t.Fatalf("prebound override should keep catalog metadata, got %+v", pm)
		}
	}
}

func TestAppPluginOptionErrorsSurfaceFromStart(t *testing.T) {
	t.Parallel()

	ref := plugin.Ref{Kind: plugin.KindTransport, Name: "dup"}
	newDesc := func() *plugin.Descriptor {
		return &plugin.Descriptor{Ref: ref, New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return struct{}{}, nil
		}}
	}
	cat := plugin.NewCatalog()
	if err := cat.Register(newDesc()); err != nil {
		t.Fatal(err)
	}

	cases := map[string][]app.Option{
		"descriptor duplicates catalog": {app.WithPluginDescriptors(newDesc()), app.WithCatalog(cat)},
		"instance bound twice":          {app.WithPluginInstance(ref, struct{}{}), app.WithPluginInstance(ref, struct{}{})},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := app.New(opts...)
			if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeAlreadyExists {
				t.Fatalf("expected AlreadyExists, got %v", err)
			}
		})
	}
	invalid := app.New(app.WithPluginInstance(plugin.Ref{}, struct{}{}))
	if err := invalid.Start(t.Context()); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for empty Ref, got %v", err)
	}
}

// stopCountingInterceptor counts Stop calls to detect leaks and double stops.
type stopCountingInterceptor struct {
	limit int
	stops atomic.Int32
}

func (s *stopCountingInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) { return next(ctx, req) }
}

func (s *stopCountingInterceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return next
}

func (s *stopCountingInterceptor) Stop(context.Context) error {
	s.stops.Add(1)
	return nil
}

type stopCountingFactory struct {
	mu        sync.Mutex
	instances []*stopCountingInterceptor
}

func (f *stopCountingFactory) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	inst := &stopCountingInterceptor{limit: cfg.Int("limit", 0)}
	f.mu.Lock()
	f.instances = append(f.instances, inst)
	f.mu.Unlock()
	return inst, nil
}

func (f *stopCountingFactory) snapshot() []*stopCountingInterceptor {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.instances)
}

func TestAppSharedFallbackFactoryFiltersNeverLeak(t *testing.T) {
	t.Parallel()

	ref := plugin.Ref{Kind: plugin.KindInterceptor, Name: "counter"}
	factory := &stopCountingFactory{}
	cfg := config.NewStore()
	cfg.SetOverride("filters.client.logical", []map[string]any{
		{"name": "counter", "plugin": "interceptor/counter", "config": map[string]any{"limit": 1}},
	})
	cliA, cliB, cliC := client.New(), client.New(), client.New()
	a := app.New(
		app.WithConfig(cfg),
		app.WithPluginInstance(ref, factory),
		app.WithClient("a", cliA),
		app.WithClient("b", cliB),
		app.WithClient("c", cliC),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	insts := factory.snapshot()
	if len(insts) != 1 {
		t.Fatalf("three clients sharing filters.client.logical must share one instance, created %d", len(insts))
	}
	for _, cli := range []*client.Client{cliA, cliB, cliC} {
		specs := cli.LogicalFilterChain().Specs()
		if len(specs) != 1 || specs[0].Interceptor != insts[0] {
			t.Fatalf("client chain not wired to the shared instance: %+v", specs)
		}
	}

	// Unchanged reload keeps the instance; a config change replaces it exactly once.
	if err := a.Reload(t.Context(), func(*config.Store) error { return nil }); err != nil {
		t.Fatalf("no-op Reload: %v", err)
	}
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("filters.client.logical", []map[string]any{
			{"name": "counter", "plugin": "interceptor/counter", "config": map[string]any{"limit": 2}},
		})
		return nil
	}); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	insts = factory.snapshot()
	if len(insts) != 2 {
		t.Fatalf("config change should create exactly one replacement, total created %d", len(insts))
	}
	if insts[0].stops.Load() != 1 || insts[1].stops.Load() != 0 {
		t.Fatalf("after reload: old stops=%d new stops=%d", insts[0].stops.Load(), insts[1].stops.Load())
	}

	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	for i, inst := range factory.snapshot() {
		if got := inst.stops.Load(); got != 1 {
			t.Fatalf("factory instance %d stopped %d times, want exactly 1", i, got)
		}
	}
}

func TestAppRejectsMalformedFilterRules(t *testing.T) {
	t.Parallel()

	ref := plugin.Ref{Kind: plugin.KindInterceptor, Name: "counter"}
	cases := map[string]func(*config.Store){
		"non-list rules": func(s *config.Store) { s.SetOverride("filters.server", "not-a-list") },
		"huge index":     func(s *config.Store) { s.SetOverride("filters.server.5000.plugin", "interceptor/counter") },
		"duplicate factory rule names": func(s *config.Store) {
			s.SetOverride("filters.server", []map[string]any{
				{"name": "dup", "plugin": "interceptor/counter"},
				{"name": "dup", "plugin": "interceptor/counter", "config": map[string]any{"limit": 3}},
			})
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := config.NewStore()
			mutate(cfg)
			factory := &stopCountingFactory{}
			a := app.New(app.WithConfig(cfg), app.WithServers(server.New()), app.WithPluginInstance(ref, factory))
			if err := a.Start(t.Context()); errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected InvalidArgument, got %v", err)
			}
			for i, inst := range factory.snapshot() {
				if inst.stops.Load() != 1 {
					t.Fatalf("instance %d created during failed Start not stopped once (%d)", i, inst.stops.Load())
				}
			}
		})
	}
}
