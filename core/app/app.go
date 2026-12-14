// Package app implements the isolated *app.App runtime container owning plugin DAG
// lifecycle, configuration store, servers, clients, and lossless graceful shutdown.
package app

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/core/transport"
)

// Option configures an isolated App container.
type Option func(*App)

// WithName sets the application name reported in Manifests and telemetry.
func WithName(name string) Option {
	return func(a *App) { a.name = name }
}

// WithVersion sets the application version.
func WithVersion(version string) Option {
	return func(a *App) { a.version = version }
}

// WithConfig attaches a config.Store to the App.
func WithConfig(store *config.Store) Option {
	return func(a *App) {
		if store != nil {
			a.config = store
		}
	}
}

// WithCatalog attaches a plugin.Catalog for descriptor-driven instantiation.
func WithCatalog(cat *plugin.Catalog) Option {
	return func(a *App) {
		if cat != nil {
			a.catalog = cat.Clone()
		}
	}
}

// WithPluginDescriptors registers additional static Descriptors directly onto this App.
func WithPluginDescriptors(descs ...*plugin.Descriptor) Option {
	return func(a *App) {
		for _, d := range descs {
			if d != nil {
				_ = a.catalog.Register(d)
				a.enabledRefs = append(a.enabledRefs, d.Ref)
			}
		}
	}
}

// WithEnabledPlugins selects specific Refs from the Catalog to instantiate at Start.
func WithEnabledPlugins(refs ...plugin.Ref) Option {
	return func(a *App) {
		a.enabledRefs = append(a.enabledRefs, refs...)
	}
}

// WithPluginInstance registers a pre-built plugin instance into this App's DAG.
func WithPluginInstance(ref plugin.Ref, inst plugin.Instance, dependsOn ...plugin.Ref) Option {
	return func(a *App) {
		a.prebound[ref] = inst
		desc := &plugin.Descriptor{
			Ref:       ref,
			DependsOn: dependsOn,
			New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
				return inst, nil
			},
		}
		_ = a.catalog.Register(desc)
		a.enabledRefs = append(a.enabledRefs, ref)
	}
}

// WithServers attaches Server instances managed by this App lifecycle.
func WithServers(srvs ...*server.Server) Option {
	return func(a *App) { a.servers = append(a.servers, srvs...) }
}

// WithClient registers a named Client instance managed by this App.
func WithClient(name string, cli *client.Client) Option {
	return func(a *App) {
		if cli != nil {
			a.clients[name] = cli
		}
	}
}

// WithPeers attaches Peer instances managed by this App for filter orchestration & introspection.
func WithPeers(peers ...*peer.Peer) Option {
	return func(a *App) {
		for _, p := range peers {
			if p != nil {
				a.peers = append(a.peers, p)
			}
		}
	}
}

// WithFilters attaches FilterSpecs directly at the App level.
func WithFilters(specs ...pipeline.FilterSpec) Option {
	return func(a *App) {
		for _, sp := range specs {
			a.appFilters = append(a.appFilters, sp.Clone())
		}
	}
}

// WithPacketFilters attaches optional low-level PacketFilterSpecs at the App level.
func WithPacketFilters(specs ...transport.PacketFilterSpec) Option {
	return func(a *App) {
		a.appPacketFilters = append(a.appPacketFilters, specs...)
	}
}

// WithTelemetry sets the App's telemetry Provider (flushed & shut down last during Shutdown).
func WithTelemetry(tp telemetry.Provider) Option {
	return func(a *App) {
		if tp != nil {
			a.telemetry = tp
		}
	}
}

// WithDeregisterHook sets a hook invoked during Shutdown right after marking unready.
func WithDeregisterHook(fn func(ctx context.Context) error) Option {
	return func(a *App) { a.onDeregister = fn }
}

// WithDrainTimings configures pre-drain wait window and maximum in-flight drain timeout.
func WithDrainTimings(preDrainWait, drainTimeout time.Duration) Option {
	return func(a *App) {
		a.preDrainWait = preDrainWait
		a.drainTimeout = drainTimeout
	}
}

// ReadyStatus summarizes the readiness of the App and each ReadyChecker plugin.
type ReadyStatus struct {
	Ready   bool              `json:"ready"`
	Plugins map[string]string `json:"plugins,omitempty"`
}

// Manifest exposes a read-only runtime snapshot for Admin introspection and CLI tools.
type Manifest struct {
	Name          string                          `json:"name"`
	Version       string                          `json:"version"`
	Ready         bool                            `json:"ready"`
	Plugins       []PluginManifest                `json:"plugins,omitempty"`
	Filters       map[string][]pipeline.FilterSpec `json:"filters,omitempty"`
	PacketFilters []transport.PacketFilterSpec    `json:"packet_filters,omitempty"`
	Contracts     *contract.Document              `json:"contracts,omitempty"`
	Config        []config.Entry                  `json:"config,omitempty"`
}

// PluginManifest describes an instantiated plugin in the App DAG.
type PluginManifest struct {
	Ref       plugin.Ref   `json:"ref"`
	Version   string       `json:"version,omitempty"`
	DependsOn []plugin.Ref `json:"depends_on,omitempty"`
	Details   any          `json:"details,omitempty"`
}

// App is an isolated runtime container holding zero global singletons.
type App struct {
	name             string
	version          string
	config           *config.Store
	catalog          *plugin.Catalog
	enabledRefs      []plugin.Ref
	prebound         map[plugin.Ref]plugin.Instance
	servers          []*server.Server
	clients          map[string]*client.Client
	peers            []*peer.Peer
	appFilters       []pipeline.FilterSpec
	appPacketFilters []transport.PacketFilterSpec
	telemetry        telemetry.Provider
	onDeregister     func(ctx context.Context) error
	preDrainWait     time.Duration
	drainTimeout     time.Duration

	mu                    sync.RWMutex
	order                 []*plugin.Descriptor
	instances             map[plugin.Ref]plugin.Instance
	factoryFilters        map[string]*managedFilterInstance
	factoryPacketFilters  map[string]*managedPacketFilterInstance
	effectiveFilters      map[string][]pipeline.FilterSpec
	effectivePacketFilter []transport.PacketFilterSpec
	started               bool
	ready                 atomic.Bool
	serveWg               sync.WaitGroup
	cancelRun             context.CancelFunc
}

// New creates a new isolated App container.
func New(opts ...Option) *App {
	a := &App{
		name:                 "argos-app",
		version:              "0.1.0",
		config:               config.NewStore(),
		catalog:              plugin.NewCatalog(),
		prebound:             make(map[plugin.Ref]plugin.Instance),
		clients:              make(map[string]*client.Client),
		telemetry:            telemetry.NoopProvider(nil),
		drainTimeout:         5 * time.Second,
		instances:            make(map[plugin.Ref]plugin.Instance),
		factoryFilters:       make(map[string]*managedFilterInstance),
		factoryPacketFilters: make(map[string]*managedPacketFilterInstance),
		effectiveFilters:     make(map[string][]pipeline.FilterSpec),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	registerDefaultFilterSchemas(a.config)
	return a
}

// FromConfig creates an App driven by cfgStore (instantiating catalog plugins unless restricted).
func FromConfig(cfgStore *config.Store, opts ...Option) *App {
	allOpts := append([]Option{WithConfig(cfgStore)}, opts...)
	return New(allOpts...)
}

// Config returns the App's isolated configuration Store.
func (a *App) Config() *config.Store { return a.config }

// Resolve implements plugin.Resolver for instantiated plugins.
func (a *App) Resolve(ref plugin.Ref) (plugin.Instance, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	inst, ok := a.instances[ref]
	return inst, ok
}

// ResolveByKind implements plugin.Resolver returning all instantiated plugins matching kind.
func (a *App) ResolveByKind(kind plugin.Kind) []plugin.Instance {
	a.mu.RLock()
	defer a.mu.RUnlock()
	var out []plugin.Instance
	for _, desc := range a.order {
		if desc.Ref.Kind == kind {
			if inst, ok := a.instances[desc.Ref]; ok {
				out = append(out, inst)
			}
		}
	}
	return out
}

// Client returns a named Client registered with the App.
func (a *App) Client(name string) (*client.Client, bool) {
	c, ok := a.clients[name]
	return c, ok
}

// Start resolves the plugin DAG, instantiates & starts plugins in topological order,
// starts all attached Servers, checks readiness, and marks the App ready.
func (a *App) Start(ctx context.Context) error {
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return errors.New(errors.CodeFailedPrecondition, "app is already started")
	}

	targetDescs, err := a.collectTargetDescriptorsLocked()
	if err != nil {
		a.mu.Unlock()
		return err
	}
	sorted, err := plugin.TopoSort(targetDescs)
	if err != nil {
		a.mu.Unlock()
		return err
	}

	a.order = sorted
	a.instances = make(map[plugin.Ref]plugin.Instance, len(sorted))
	a.mu.Unlock()

	var startedPlugins []plugin.Ref
	rollback := func() {
		for i := len(startedPlugins) - 1; i >= 0; i-- {
			ref := startedPlugins[i]
			if inst, ok := a.Resolve(ref); ok {
				if st, ok := inst.(plugin.Stopper); ok {
					_ = st.Stop(context.Background())
				}
			}
		}
	}

	for _, desc := range sorted {
		prefix := desc.ConfigPrefix
		if prefix == "" {
			prefix = string(desc.Ref.Kind) + "." + desc.Ref.Name
		}
		inst, err := desc.New(ctx, a.config.Sub(prefix), a)
		if err != nil {
			rollback()
			return errors.Wrap(errors.CodeInternal, "failed to construct plugin "+desc.Ref.String(), err)
		}
		a.mu.Lock()
		a.instances[desc.Ref] = inst
		a.mu.Unlock()

		if st, ok := inst.(plugin.Starter); ok {
			if err := st.Start(ctx); err != nil {
				rollback()
				return errors.Wrap(errors.CodeInternal, "failed to start plugin "+desc.Ref.String(), err)
			}
			startedPlugins = append(startedPlugins, desc.Ref)
		} else if _, isStopper := inst.(plugin.Stopper); isStopper {
			startedPlugins = append(startedPlugins, desc.Ref)
		}
	}

	if err := a.reconcileFilters(ctx, a.config); err != nil {
		rollback()
		return err
	}

	runCtx, cancel := context.WithCancel(context.Background())
	a.mu.Lock()
	a.cancelRun = cancel
	a.started = true
	a.mu.Unlock()

	for _, srv := range a.servers {
		s := srv
		a.serveWg.Add(1)
		go func() {
			defer a.serveWg.Done()
			_ = s.Serve(runCtx)
		}()
	}

	status := a.ReadyReport(ctx)
	if !status.Ready {
		_ = a.Shutdown(context.Background())
		return errors.New(errors.CodeUnavailable, "app failed initial readiness check")
	}
	a.ready.Store(true)
	return nil
}

// Ready reports whether the App is currently ready to serve traffic.
func (a *App) Ready() bool {
	return a.ready.Load()
}

// ReadyReport checks all plugin ReadyChecker instances and returns per-plugin status.
func (a *App) ReadyReport(ctx context.Context) ReadyStatus {
	a.mu.RLock()
	order := append([]*plugin.Descriptor(nil), a.order...)
	a.mu.RUnlock()

	status := ReadyStatus{
		Ready:   true,
		Plugins: make(map[string]string, len(order)),
	}
	for _, desc := range order {
		inst, ok := a.Resolve(desc.Ref)
		if !ok {
			continue
		}
		if rc, ok := inst.(plugin.ReadyChecker); ok {
			if err := rc.Ready(ctx); err != nil {
				status.Ready = false
				status.Plugins[desc.Ref.String()] = "unready: " + err.Error()
				continue
			}
		}
		status.Plugins[desc.Ref.String()] = "ready"
	}
	return status
}

// Reload applies a dynamic configuration update, notifies affected Reloader plugins,
// and atomically reconciles Filter and PacketFilter chains.
func (a *App) Reload(ctx context.Context, prepare func(draft *config.Store) error) error {
	return a.config.Reload(ctx, prepare, func(reloadCtx context.Context, _ []string, next *config.Store) error {
		a.mu.RLock()
		order := append([]*plugin.Descriptor(nil), a.order...)
		a.mu.RUnlock()

		for _, desc := range order {
			inst, ok := a.Resolve(desc.Ref)
			if !ok {
				continue
			}
			if rl, ok := inst.(plugin.Reloader); ok {
				prefix := desc.ConfigPrefix
				if prefix == "" {
					prefix = string(desc.Ref.Kind) + "." + desc.Ref.Name
				}
				if err := rl.Reload(reloadCtx, next.Sub(prefix)); err != nil {
					return err
				}
			}
		}
		return a.reconcileFilters(reloadCtx, next)
	})
}

// Shutdown executes the full 7-step graceful shutdown sequence:
// MarkNotReady -> Deregister -> PreDrainWait -> StopAccept & DrainInFlight (bounded by DrainTimeout)
// -> Stop factory filters & Reverse DAG Stop -> Flush & Shutdown Telemetry.
func (a *App) Shutdown(ctx context.Context) error {
	// 1. MarkNotReady
	a.ready.Store(false)

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// 2. Deregister
	if a.onDeregister != nil {
		recordErr(a.onDeregister(ctx))
	}

	// 3. PreDrainWait
	if a.preDrainWait > 0 {
		timer := time.NewTimer(a.preDrainWait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			recordErr(errors.From(ctx.Err()))
		}
	}

	// 4. StopAccept & DrainInFlight
	drainCtx := ctx
	var cancelDrain context.CancelFunc
	if a.drainTimeout > 0 {
		drainCtx, cancelDrain = context.WithTimeout(ctx, a.drainTimeout)
	}
	for _, srv := range a.servers {
		recordErr(srv.Drain(drainCtx))
	}
	if cancelDrain != nil {
		cancelDrain()
	}

	a.mu.Lock()
	if a.cancelRun != nil {
		a.cancelRun()
	}
	order := append([]*plugin.Descriptor(nil), a.order...)
	a.started = false
	a.mu.Unlock()

	a.serveWg.Wait()

	// Stop factory-created filter instances before their backing plugins shut down.
	a.stopFactoryFilters(ctx)

	// 5. Reverse DAG Stop
	for i := len(order) - 1; i >= 0; i-- {
		desc := order[i]
		inst, ok := a.Resolve(desc.Ref)
		if !ok {
			continue
		}
		if st, ok := inst.(plugin.Stopper); ok {
			recordErr(st.Stop(ctx))
		}
	}

	// 6 & 7. Flush & Shutdown Telemetry last
	if a.telemetry != nil {
		recordErr(a.telemetry.Flush(ctx))
		recordErr(a.telemetry.Shutdown(ctx))
	}

	return firstErr
}

// Inspect returns a read-only runtime Manifest for Admin introspection.
func (a *App) Inspect() Manifest {
	a.mu.RLock()
	order := append([]*plugin.Descriptor(nil), a.order...)
	var filtersCopy map[string][]pipeline.FilterSpec
	if len(a.effectiveFilters) > 0 {
		filtersCopy = make(map[string][]pipeline.FilterSpec, len(a.effectiveFilters))
		for k, list := range a.effectiveFilters {
			filtersCopy[k] = cloneFilterSpecs(list)
		}
	}
	packetsCopy := slices.Clone(a.effectivePacketFilter)
	a.mu.RUnlock()

	m := Manifest{
		Name:          a.name,
		Version:       a.version,
		Ready:         a.ready.Load(),
		Filters:       filtersCopy,
		PacketFilters: packetsCopy,
		Config:        a.config.Explain(),
	}
	for _, desc := range order {
		pm := PluginManifest{
			Ref:       desc.Ref,
			Version:   desc.Version,
			DependsOn: desc.DependsOn,
		}
		if inst, ok := a.Resolve(desc.Ref); ok {
			if insp, ok := inst.(plugin.Inspector); ok {
				pm.Details = insp.Inspect()
			}
		}
		m.Plugins = append(m.Plugins, pm)
	}
	if len(a.servers) > 0 && a.servers[0].Contracts() != nil {
		m.Contracts = a.servers[0].Contracts().Document(a.version)
	}
	return m
}

func (a *App) collectTargetDescriptorsLocked() ([]*plugin.Descriptor, error) {
	if len(a.enabledRefs) == 0 {
		return a.catalog.List(), nil
	}
	seen := make(map[plugin.Ref]struct{}, len(a.enabledRefs))
	var out []*plugin.Descriptor
	for _, ref := range a.enabledRefs {
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		desc, ok := a.catalog.Get(ref)
		if !ok {
			return nil, errors.Newf(errors.CodeNotFound, "enabled plugin %s not found in catalog", ref.String()).
				WithRemediation("Register the plugin descriptor in Catalog or remove it from enabled plugins.")
		}
		out = append(out, desc)
	}
	return out, nil
}
