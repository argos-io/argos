package app_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
)

type providerPlugin struct {
	name   string
	prio   int
	events *[]string
	mu     *sync.Mutex
	specs  []pipeline.FilterSpec
}

func (p *providerPlugin) Start(context.Context) error {
	p.mu.Lock()
	*p.events = append(*p.events, "start:"+p.name)
	p.mu.Unlock()
	return nil
}

func (p *providerPlugin) Stop(context.Context) error {
	p.mu.Lock()
	*p.events = append(*p.events, "stop:"+p.name)
	p.mu.Unlock()
	return nil
}

func (p *providerPlugin) Filters() []pipeline.FilterSpec { return p.specs }

type statefulCounterInterceptor struct {
	limit    int
	calls    atomic.Int64
	reloaded atomic.Int64
	stopped  atomic.Bool
}

func (s *statefulCounterInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		n := int(s.calls.Add(1))
		if s.limit > 0 && n > s.limit {
			return nil, errors.New(errors.CodeResourceExhausted, "rate limit exceeded")
		}
		return next(ctx, req)
	}
}

func (s *statefulCounterInterceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return next
}

func (s *statefulCounterInterceptor) Stop(context.Context) error {
	s.stopped.Store(true)
	return nil
}

type reloadableFilter struct {
	prefix string
	mu     sync.RWMutex
	trace  *[]string
}

func (r *reloadableFilter) Reload(_ context.Context, cfg config.Decoder) error {
	r.mu.Lock()
	r.prefix = cfg.String("tag", "default")
	r.mu.Unlock()
	return nil
}

func (r *reloadableFilter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		r.mu.RLock()
		tag := r.prefix
		r.mu.RUnlock()
		*r.trace = append(*r.trace, "reloadable:"+tag)
		return next(ctx, req)
	}
}

func (r *reloadableFilter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return next
}

type counterFactoryPlugin struct {
	created   atomic.Int32
	instances []*statefulCounterInterceptor
}

func (c *counterFactoryPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	c.created.Add(1)
	inst := &statefulCounterInterceptor{limit: cfg.Int("limit", 10)}
	c.instances = append(c.instances, inst)
	return inst, nil
}

type reloadFactoryPlugin struct {
	trace   *[]string
	created atomic.Int32
}

func (r *reloadFactoryPlugin) NewFilter(_ context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	r.created.Add(1)
	return &reloadableFilter{prefix: cfg.String("tag", "v1"), trace: r.trace}, nil
}

type pktProviderPlugin struct {
	events *[]string
	mu     *sync.Mutex
}

func (p *pktProviderPlugin) PacketFilters() []transport.PacketFilterSpec {
	return []transport.PacketFilterSpec{{
		Name:     "pkt-audit",
		Priority: 50,
		Filter: transport.FuncPacketFilter{
			Read: func(next transport.PacketHandler) transport.PacketHandler {
				return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
					p.mu.Lock()
					*p.events = append(*p.events, "pkt:"+info.Protocol)
					p.mu.Unlock()
					return next(ctx, info, pkt)
				}
			},
		},
	}}
}

func TestAppFilterProviderDecoupledDAGVsPriorityAndHotReload(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var events []string
	var reloadTrace []string

	refTel := plugin.Ref{Kind: plugin.KindTelemetry, Name: "otel"}
	refRec := plugin.Ref{Kind: plugin.KindInterceptor, Name: "recovery"}
	refRL := plugin.Ref{Kind: plugin.KindInterceptor, Name: "ratelimit"}
	refRel := plugin.Ref{Kind: plugin.KindInterceptor, Name: "reloadable"}
	refPkt := plugin.Ref{Kind: plugin.KindInterceptor, Name: "pkt"}

	telPlugin := &providerPlugin{
		name:   "otel",
		events: &events,
		mu:     &mu,
		specs: []pipeline.FilterSpec{{
			Name:     "otel-server",
			Priority: pipeline.PriorityTelemetry, // 200 (starts FIRST, wraps INNER than recovery)
			Stages:   []pipeline.Stage{pipeline.StageServer},
			Interceptor: pipeline.FuncInterceptor{
				Unary: func(next pipeline.Handler) pipeline.Handler {
					return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
						mu.Lock()
						events = append(events, "run:otel")
						mu.Unlock()
						return next(ctx, req)
					}
				},
			},
		}},
	}
	recPlugin := &providerPlugin{
		name:   "recovery",
		events: &events,
		mu:     &mu,
		specs: []pipeline.FilterSpec{{
			Name:     "recovery-server",
			Priority: pipeline.PriorityRecovery, // 100 (depends on otel startup, wraps OUTER than otel)
			Stages:   []pipeline.Stage{pipeline.StageServer},
			Interceptor: pipeline.FuncInterceptor{
				Unary: func(next pipeline.Handler) pipeline.Handler {
					return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
						mu.Lock()
						events = append(events, "run:recovery")
						mu.Unlock()
						return next(ctx, req)
					}
				},
			},
		}},
	}

	rlFactory := &counterFactoryPlugin{}
	relFactory := &reloadFactoryPlugin{trace: &reloadTrace}

	cfg := config.NewStore()
	if _, err := cfg.LoadFlags([]string{
		"--set", "filters.server[0].name=rl-destructive",
		"--set", "filters.server[0].plugin=interceptor/ratelimit",
		"--set", "filters.server[0].match.side_effects=destructive",
		"--set", "filters.server[0].match.exclude_methods=*/*Safe",
		"--set", "filters.server[0].config.limit=2",
		"--set", "filters.server[1].name=rel-rule",
		"--set", "filters.server[1].plugin=interceptor/reloadable",
		"--set", "filters.server[1].config.tag=v1",
	}); err != nil {
		t.Fatalf("LoadFlags failed: %v", err)
	}

	srv := server.New()
	a := app.New(
		app.WithName("filter-app"),
		app.WithConfig(cfg),
		app.WithServers(srv),
		app.WithPluginInstance(refTel, telPlugin),
		app.WithPluginInstance(refRec, recPlugin, refTel), // recovery depends on telemetry!
		app.WithPluginInstance(refRL, rlFactory),
		app.WithPluginInstance(refRel, relFactory),
		app.WithPluginInstance(refPkt, &pktProviderPlugin{events: &events, mu: &mu}),
	)

	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start failed: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	// Verify startup DAG (otel before recovery) while Filter execution order is Priority (recovery 100 before otel 200)!
	destrInfo := pipeline.CallInfo{
		Stage:     pipeline.StageServer,
		Service:   "order.Svc",
		Method:    "Delete",
		Operation: &contract.Operation{Service: "order.Svc", Name: "Delete", SideEffect: contract.SideEffectDestructive},
	}
	safeInfo := pipeline.CallInfo{
		Stage:     pipeline.StageServer,
		Service:   "order.Svc",
		Method:    "DeleteSafe",
		Operation: &contract.Operation{Service: "order.Svc", Name: "DeleteSafe", SideEffect: contract.SideEffectDestructive},
	}

	h := srv.FilterChain().WrapUnary(destrInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		mu.Lock()
		events = append(events, "run:biz")
		mu.Unlock()
		return &message.Envelope{}, nil
	})
	if _, err := h(t.Context(), &message.Envelope{}); err != nil {
		t.Fatalf("call 1 failed: %v", err)
	}
	if _, err := h(t.Context(), &message.Envelope{}); err != nil {
		t.Fatalf("call 2 failed: %v", err)
	}
	// Limit=2 -> 3rd call hits ResourceExhausted
	if _, err := h(t.Context(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on 3rd destructive call, got %v", err)
	}
	// Excluded method bypasses ratelimit!
	if _, err := srv.FilterChain().WrapUnary(safeInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})(t.Context(), &message.Envelope{}); err != nil {
		t.Fatalf("expected excluded method to pass without ratelimit, got %v", err)
	}

	wantStartAndExec := []string{
		"start:otel",
		"start:recovery",
		"run:recovery",
		"run:otel",
		"run:biz",
	}
	mu.Lock()
	gotPrefix := slices.Clone(events[:5])
	mu.Unlock()
	if !slices.Equal(gotPrefix, wantStartAndExec) {
		t.Fatalf("unexpected DAG start vs Priority filter execution:\n got: %v\nwant: %v", gotPrefix, wantStartAndExec)
	}

	// Verify PacketFilterProvider attached cleanly and Inspect() populates Manifest.
	if !srv.PacketFilterChain().HasFilters() {
		t.Fatalf("expected PacketFilterChain to have pkt-audit")
	}
	manifest := a.Inspect()
	if len(manifest.Filters["server"]) != 4 || len(manifest.PacketFilters) != 1 {
		t.Fatalf("unexpected Manifest filters: %+v packet=%+v", manifest.Filters, manifest.PacketFilters)
	}

	// Reload:
	// - Disable otel-server
	// - Keep rl-destructive unchanged -> MUST reuse same stateful instance (still at count 2 -> next hits limit!)
	// - Update rel-rule config tag=v2 -> Reloadable filter reloads in-place without reconstructing!
	err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("filters.server", []map[string]any{
			{
				"name":   "rl-destructive",
				"plugin": "interceptor/ratelimit",
				"match": map[string]any{
					"side_effects":    []string{"destructive"},
					"exclude_methods": []string{"*/*Safe"},
				},
				"config": map[string]any{"limit": 2},
			},
			{
				"name":   "rel-rule",
				"plugin": "interceptor/reloadable",
				"config": map[string]any{"tag": "v2"},
			},
			{
				"name":    "otel-server",
				"enabled": false,
			},
		})
		return nil
	})
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}

	if rlFactory.created.Load() != 1 || relFactory.created.Load() != 1 {
		t.Fatalf("expected unchanged/reloadable rules to preserve instances: rl=%d rel=%d", rlFactory.created.Load(), relFactory.created.Load())
	}

	// Verify otel disabled and rel-rule updated in-place to v2 while rl still enforces existing state
	hAfter := srv.FilterChain().WrapUnary(safeInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{}, nil
	})
	_, _ = hAfter(t.Context(), &message.Envelope{})
	if len(reloadTrace) == 0 || reloadTrace[len(reloadTrace)-1] != "reloadable:v2" {
		t.Fatalf("expected reloadable filter updated to tag v2, trace=%v", reloadTrace)
	}
	for _, sp := range a.Inspect().Filters["server"] {
		if sp.Name == "otel-server" {
			t.Fatalf("expected otel-server disabled after reload, still present: %+v", sp)
		}
	}

	// Change non-reloader rl-destructive limit=5 -> creates new instance AND stops old instance!
	err = a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("filters.server", []map[string]any{
			{
				"name":   "rl-destructive",
				"plugin": "interceptor/ratelimit",
				"match":  map[string]any{"side_effects": []string{"destructive"}},
				"config": map[string]any{"limit": 5},
			},
		})
		return nil
	})
	if err != nil {
		t.Fatalf("Reload replacing ratelimit failed: %v", err)
	}
	if rlFactory.created.Load() != 2 || !rlFactory.instances[0].stopped.Load() {
		t.Fatalf("expected old ratelimit instance stopped and new one created: created=%d stopped=%v",
			rlFactory.created.Load(), rlFactory.instances[0].stopped.Load())
	}
}

type taggedPacketFilter struct {
	tag     string
	stopped atomic.Bool
}

func (p *taggedPacketFilter) OnRead(next transport.PacketHandler) transport.PacketHandler {
	return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
		res, err := next(ctx, info, pkt)
		if err == nil && res != nil {
			res.Headers = message.EnsureMetadata(res.Headers)
			res.Headers.Set("x-pkt-tag", p.tag)
		}
		return res, err
	}
}

func (p *taggedPacketFilter) OnWrite(next transport.PacketHandler) transport.PacketHandler {
	return next
}

func (p *taggedPacketFilter) Stop(context.Context) error {
	p.stopped.Store(true)
	return nil
}

type pktFactoryPlugin struct {
	mu        sync.Mutex
	instances []*taggedPacketFilter
}

func (f *pktFactoryPlugin) NewPacketFilter(_ context.Context, cfg config.Decoder) (transport.PacketFilter, error) {
	inst := &taggedPacketFilter{tag: cfg.String("tag", "unset")}
	f.mu.Lock()
	f.instances = append(f.instances, inst)
	f.mu.Unlock()
	return inst, nil
}

func TestAppFilterIsolationPacketFilterFactoryAndRollback(t *testing.T) {
	t.Parallel()

	refRL := plugin.Ref{Kind: plugin.KindInterceptor, Name: "ratelimit"}
	refPkt := plugin.Ref{Kind: plugin.KindInterceptor, Name: "pktfactory"}

	// Build two completely isolated Apps concurrently with distinct --set flags.
	rl1 := &counterFactoryPlugin{}
	pf1 := &pktFactoryPlugin{}
	cfg1 := config.NewStore()
	if _, err := cfg1.LoadFlags([]string{
		"--set", "filters.server[0].name=rl-app1",
		"--set", "filters.server[0].plugin=interceptor/ratelimit",
		"--set", "filters.server[0].config.limit=10",
		"--set", "filters.packet[0].name=pkt-app1",
		"--set", "filters.packet[0].plugin=interceptor/pktfactory",
		"--set", "filters.packet[0].match.protocols=binary",
		"--set", "filters.packet[0].config.tag=tag-app1",
	}); err != nil {
		t.Fatalf("cfg1 LoadFlags failed: %v", err)
	}
	srv1 := server.New()
	a1 := app.New(
		app.WithName("iso-app-1"),
		app.WithConfig(cfg1),
		app.WithServers(srv1),
		app.WithPluginInstance(refRL, rl1),
		app.WithPluginInstance(refPkt, pf1),
	)

	rl2 := &counterFactoryPlugin{}
	pf2 := &pktFactoryPlugin{}
	cfg2 := config.NewStore()
	if _, err := cfg2.LoadFlags([]string{
		"--set", "filters.server[0].name=rl-app2",
		"--set", "filters.server[0].plugin=interceptor/ratelimit",
		"--set", "filters.server[0].config.limit=99",
		"--set", "filters.packet[0].name=pkt-app2",
		"--set", "filters.packet[0].plugin=interceptor/pktfactory",
		"--set", "filters.packet[0].match.protocols=httpjson",
		"--set", "filters.packet[0].config.tag=tag-app2",
	}); err != nil {
		t.Fatalf("cfg2 LoadFlags failed: %v", err)
	}
	srv2 := server.New()
	a2 := app.New(
		app.WithName("iso-app-2"),
		app.WithConfig(cfg2),
		app.WithServers(srv2),
		app.WithPluginInstance(refRL, rl2),
		app.WithPluginInstance(refPkt, pf2),
	)

	if err := a1.Start(t.Context()); err != nil {
		t.Fatalf("a1 Start failed: %v", err)
	}
	defer func() { _ = a1.Shutdown(t.Context()) }()
	if err := a2.Start(t.Context()); err != nil {
		t.Fatalf("a2 Start failed: %v", err)
	}
	defer func() { _ = a2.Shutdown(t.Context()) }()

	// Verify complete isolation between App 1 and App 2.
	m1 := a1.Inspect()
	m2 := a2.Inspect()
	if len(m1.Filters["server"]) != 1 || m1.Filters["server"][0].Name != "rl-app1" {
		t.Fatalf("unexpected App 1 filters: %+v", m1.Filters["server"])
	}
	if len(m2.Filters["server"]) != 1 || m2.Filters["server"][0].Name != "rl-app2" {
		t.Fatalf("unexpected App 2 filters: %+v", m2.Filters["server"])
	}
	if len(m1.PacketFilters) != 1 || !slices.Equal(m1.PacketFilters[0].Match.Protocols, []string{"binary"}) {
		t.Fatalf("unexpected App 1 packet filters: %+v", m1.PacketFilters)
	}
	if len(m2.PacketFilters) != 1 || !slices.Equal(m2.PacketFilters[0].Match.Protocols, []string{"httpjson"}) {
		t.Fatalf("unexpected App 2 packet filters: %+v", m2.PacketFilters)
	}

	// Failed Reload: valid change to filters.server + invalid plugin in filters.packet MUST roll back completely!
	err := a1.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("filters.server", []map[string]any{
			{
				"name":   "rl-replacement",
				"plugin": "interceptor/ratelimit",
				"config": map[string]any{"limit": 777},
			},
		})
		draft.SetOverride("filters.packet", []map[string]any{
			{
				"name":   "broken-pkt",
				"plugin": "interceptor/does-not-exist",
			},
		})
		return nil
	})
	if errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected CodeNotFound on failed Reload, got %v", err)
	}

	// Server FilterChain must remain completely untouched ("rl-app1") and Phase 1 replacement must have stopped!
	liveSpecs := srv1.FilterChain().Specs()
	if len(liveSpecs) != 1 || liveSpecs[0].Name != "rl-app1" {
		t.Fatalf("two-phase reload failed to keep live FilterChain intact: %+v", liveSpecs)
	}
	if len(rl1.instances) != 2 || !rl1.instances[1].stopped.Load() || rl1.instances[0].stopped.Load() {
		t.Fatalf("expected uncommitted factory instance stopped on rollback and active kept alive: len=%d", len(rl1.instances))
	}
	// App 2 remains completely unaffected.
	if len(srv2.FilterChain().Specs()) != 1 || srv2.FilterChain().Specs()[0].Name != "rl-app2" {
		t.Fatalf("App 2 should remain isolated from App 1 rollback")
	}
}
