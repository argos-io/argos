// Package app implements the isolated *app.App runtime container owning plugin DAG
// lifecycle, configuration store, servers, clients, and lossless graceful shutdown.
package app

import (
	"context"
	"reflect"
	"slices"
	"sort"
	"strings"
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
//
// The Catalog is cloned and applied before any WithPluginDescriptors/WithPluginInstance
// option regardless of option order, so it never discards descriptors or instances
// registered by earlier options. If WithCatalog is given more than once, the last wins.
func WithCatalog(cat *plugin.Catalog) Option {
	return func(a *App) {
		if cat != nil {
			a.optCatalog = cat
		}
	}
}

// WithPluginDescriptors registers additional static Descriptors directly onto this App.
// Registration failures (e.g. a Ref already present in the Catalog) are reported by Start.
func WithPluginDescriptors(descs ...*plugin.Descriptor) Option {
	return func(a *App) {
		for _, d := range descs {
			if d != nil {
				a.optDescs = append(a.optDescs, d)
				a.descRefs = append(a.descRefs, d.Ref)
			}
		}
	}
}

// WithEnabledPlugins selects specific Refs from the Catalog to instantiate at Start.
// Calling WithEnabledPlugins activates allow-list mode; prebound instances registered via
// WithPluginInstance and descriptors added via WithPluginDescriptors remain active alongside
// the allow-listed refs and their transitive DependsOn dependencies.
func WithEnabledPlugins(refs ...plugin.Ref) Option {
	return func(a *App) {
		a.hasAllowList = true
		a.enabledRefs = append(a.enabledRefs, refs...)
	}
}

// WithPluginInstance registers a pre-built plugin instance into this App's DAG.
//
// A prebound instance takes precedence over a Catalog descriptor with the same Ref (the
// descriptor's metadata is kept, its factory is bypassed) without turning off remaining
// Catalog descriptors when WithEnabledPlugins was not called. Binding the same Ref twice or
// an invalid Ref/nil instance is reported as an error by Start.
func WithPluginInstance(ref plugin.Ref, inst plugin.Instance, dependsOn ...plugin.Ref) Option {
	return func(a *App) {
		switch {
		case ref.Kind == "" || ref.Name == "":
			a.optErrs = append(a.optErrs, errors.New(errors.CodeInvalidArgument,
				"plugin instance Ref must have non-empty Kind and Name"))
			return
		case inst == nil:
			a.optErrs = append(a.optErrs, errors.Newf(errors.CodeInvalidArgument,
				"plugin instance %s cannot be nil", ref.String()))
			return
		}
		if _, dup := a.prebound[ref]; dup {
			a.optErrs = append(a.optErrs, errors.Newf(errors.CodeAlreadyExists,
				"plugin instance %s bound more than once", ref.String()).
				WithRemediation("Pass a single WithPluginInstance option per plugin Ref."))
			return
		}
		a.prebound[ref] = inst
		a.preboundDeps[ref] = slices.Clone(dependsOn)
		a.preboundOrder = append(a.preboundOrder, ref)
	}
}

// WithServers attaches Server instances managed by this App lifecycle.
func WithServers(srvs ...*server.Server) Option {
	return func(a *App) {
		for _, s := range srvs {
			if s != nil {
				a.servers = append(a.servers, s)
			}
		}
	}
}

// WithClient borrows a named Client for filter orchestration; the caller owns its resources.
func WithClient(name string, cli *client.Client) Option {
	return func(a *App) {
		if cli != nil {
			if prev, ok := a.clients[name]; ok && prev != cli {
				delete(a.managedClients, prev)
			}
			a.clients[name] = cli
		}
	}
}

// WithManagedClient transfers ownership of the client, its selector and transport
// to this App. Use WithClient for shared or externally managed resources.
func WithManagedClient(name string, cli *client.Client) Option {
	return func(a *App) {
		if cli != nil {
			if prev, ok := a.clients[name]; ok && prev != cli {
				delete(a.managedClients, prev)
			}
			a.clients[name] = cli
			a.managedClients[cli] = true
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
		for _, sp := range specs {
			a.appPacketFilters = append(a.appPacketFilters, sp.Clone())
		}
	}
}

// WithTelemetry sets the App's telemetry Provider (flushed & shut down last during Shutdown).
func WithTelemetry(tp telemetry.Provider) Option {
	return func(a *App) {
		if tp != nil {
			a.telemetry = tp
			a.explicitTelemetry = true
		}
	}
}

// WithDeregisterHook sets a hook invoked during Shutdown right after marking unready.
func WithDeregisterHook(fn func(ctx context.Context) error) Option {
	return func(a *App) { a.onDeregister = fn }
}

// WithDrainTimings configures pre-drain wait window and shared server and plugin drain timeout.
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
	Name          string                           `json:"name"`
	Version       string                           `json:"version"`
	Ready         bool                             `json:"ready"`
	Plugins       []PluginManifest                 `json:"plugins,omitempty"`
	Filters       map[string][]pipeline.FilterSpec `json:"filters,omitempty"`
	PacketFilters []transport.PacketFilterSpec     `json:"packet_filters,omitempty"`
	Contracts     *contract.Document               `json:"contracts,omitempty"`
	Config        []config.Entry                   `json:"config,omitempty"`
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
	name              string
	version           string
	config            *config.Store
	catalog           *plugin.Catalog
	hasAllowList      bool
	enabledRefs       []plugin.Ref
	descRefs          []plugin.Ref
	preboundOrder     []plugin.Ref
	prebound          map[plugin.Ref]plugin.Instance
	preboundDeps      map[plugin.Ref][]plugin.Ref
	servers           []*server.Server
	clients           map[string]*client.Client
	managedClients    map[*client.Client]bool
	peers             []*peer.Peer
	appFilters        []pipeline.FilterSpec
	appPacketFilters  []transport.PacketFilterSpec
	telemetry         telemetry.Provider
	explicitTelemetry bool
	onDeregister      func(ctx context.Context) error
	preDrainWait      time.Duration
	drainTimeout      time.Duration

	// Option staging: applied once in New in a fixed order (catalog -> descriptors) so the
	// result does not depend on option order. optErrs is reported by Start.
	optCatalog *plugin.Catalog
	optDescs   []*plugin.Descriptor
	optErrs    []error

	// lifecycleMu serializes Start, Shutdown, and Reload end-to-end; state is guarded by it
	// and mirrored in stateFlag for lock-free fast-path checks.
	lifecycleMu sync.Mutex
	state       lifecycleState
	stateFlag   atomic.Int32

	mu                    sync.RWMutex
	order                 []*plugin.Descriptor
	instances             map[plugin.Ref]plugin.Instance
	factoryFilters        map[string]*managedFilterInstance
	factoryPacketFilters  map[string]*managedPacketFilterInstance
	effectiveFilters      map[string][]pipeline.FilterSpec
	effectivePacketFilter []transport.PacketFilterSpec
	ready                 atomic.Bool
	serveWg               sync.WaitGroup
	cancelRun             context.CancelFunc

	// serveMu guards the startup window during which Server.Serve failures fail Start
	// instead of being logged; stopping suppresses errors caused by Shutdown itself.
	serveMu       sync.Mutex
	serveStartup  bool
	serveStartErr error
	stopping      atomic.Bool
}

// lifecycleState is the explicit App lifecycle: New -> Running -> Stopped. A Start that
// fails before servers run rolls back to New (retry allowed); a Start that fails after
// servers were launched (readiness or early Serve failure) tears down to Stopped.
type lifecycleState int32

const (
	stateNew lifecycleState = iota
	stateRunning
	stateStopped
)

func (a *App) setStateLocked(s lifecycleState) {
	a.state = s
	a.stateFlag.Store(int32(s))
}

// New creates a new isolated App container.
func New(opts ...Option) *App {
	a := &App{
		name:                 "argos-app",
		version:              "0.1.0",
		config:               config.NewStore(),
		prebound:             make(map[plugin.Ref]plugin.Instance),
		preboundDeps:         make(map[plugin.Ref][]plugin.Ref),
		clients:              make(map[string]*client.Client),
		managedClients:       make(map[*client.Client]bool),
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
	if a.optCatalog != nil {
		a.catalog = a.optCatalog.Clone()
	} else {
		a.catalog = plugin.NewCatalog()
	}
	for _, d := range a.optDescs {
		if err := a.catalog.Register(d); err != nil {
			a.optErrs = append(a.optErrs, err)
		}
	}
	a.optCatalog, a.optDescs = nil, nil
	registerDefaultFilterSchemas(a.config)
	for _, desc := range a.catalog.List() {
		if desc == nil {
			continue
		}
		registerDescriptorFields(a.config, desc, false)
		if paths := sensitiveSchemaPaths(configPrefix(desc), desc.ConfigSchema); len(paths) > 0 {
			a.config.MarkSensitive(paths...)
		}
	}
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
//
// Start, Shutdown, and Reload are serialized. Calling Start on a running or shut-down App
// returns CodeFailedPrecondition. If a plugin fails to construct or start (or filter
// reconciliation fails), already started plugins are stopped in reverse order, the plugin
// whose Start failed is stopped too when it implements plugin.Stopper, and the App returns
// to its initial state. If initial readiness fails or a Server's Serve fails before
// readiness completes, the App is torn down (servers drained, plugins stopped, telemetry
// shut down) and can no longer be started.
func (a *App) Start(ctx context.Context) error {
	a.lifecycleMu.Lock()
	defer a.lifecycleMu.Unlock()

	switch a.state {
	case stateRunning:
		return errors.New(errors.CodeFailedPrecondition, "app is already started")
	case stateStopped:
		return errors.New(errors.CodeFailedPrecondition, "app has been shut down and cannot be restarted").
			WithRemediation("Create a new App container instead of restarting a shut-down one.")
	}
	if err := a.optionError(); err != nil {
		return err
	}

	targetDescs, err := a.collectTargetDescriptors()
	if err != nil {
		return err
	}
	sorted, err := plugin.TopoSort(targetDescs)
	if err != nil {
		return errors.From(err)
	}

	a.mu.Lock()
	a.order = sorted
	a.instances = make(map[plugin.Ref]plugin.Instance, len(sorted))
	a.mu.Unlock()

	stopCtx := context.WithoutCancel(ctx)
	prevTelemetry := a.telemetry
	var stoppable []plugin.Stopper
	var stoppedList []any
	isStopped := func(inst any) bool {
		for _, s := range stoppedList {
			if sameRuntimeInstance(s, inst) {
				return true
			}
		}
		return false
	}
	rollback := func(failed plugin.Instance) {
		if st, ok := failed.(plugin.Stopper); ok {
			_ = st.Stop(stopCtx)
			stoppedList = append(stoppedList, failed)
		}
		for i := len(stoppable) - 1; i >= 0; i-- {
			_ = stoppable[i].Stop(stopCtx)
			stoppedList = append(stoppedList, stoppable[i])
		}
		a.mu.Lock()
		curTel := a.telemetry
		if !a.explicitTelemetry && curTel != nil && curTel != prevTelemetry {
			a.telemetry = prevTelemetry
			a.mu.Unlock()
			if !isStopped(curTel) {
				_ = curTel.Shutdown(stopCtx)
			}
		} else {
			a.mu.Unlock()
		}
		a.mu.Lock()
		a.order = nil
		a.instances = make(map[plugin.Ref]plugin.Instance)
		a.mu.Unlock()
	}

	for _, desc := range sorted {
		if desc.New == nil {
			rollback(nil)
			return errors.Newf(errors.CodeInvalidArgument, "plugin %s has no factory", desc.Ref.String()).
				WithRemediation("Set Descriptor.New or bind an instance with WithPluginInstance.")
		}
		registerDescriptorFields(a.config, desc, false)
		if paths := sensitiveSchemaPaths(configPrefix(desc), desc.ConfigSchema); len(paths) > 0 {
			a.config.MarkSensitive(paths...)
		}
		inst, err := desc.New(ctx, a.config.Sub(configPrefix(desc)), a)
		if err != nil {
			rollback(nil)
			return errors.Wrap(errors.CodeInternal, "failed to construct plugin "+desc.Ref.String(), err)
		}
		a.mu.Lock()
		a.instances[desc.Ref] = inst
		a.mu.Unlock()

		if !a.explicitTelemetry && desc.Ref.Kind == plugin.KindTelemetry {
			if tp, ok := inst.(telemetry.Provider); ok {
				a.telemetry = tp
			}
		}

		if st, ok := inst.(plugin.Starter); ok {
			if err := st.Start(ctx); err != nil {
				rollback(inst)
				return errors.Wrap(errors.CodeInternal, "failed to start plugin "+desc.Ref.String(), err)
			}
		}
		if sp, ok := inst.(plugin.Stopper); ok {
			stoppable = append(stoppable, sp)
		}
	}

	if err := a.reconcileFilters(ctx, a.config); err != nil {
		rollback(nil)
		return err
	}

	runCtx, cancel := context.WithCancel(context.Background())
	a.mu.Lock()
	a.cancelRun = cancel
	a.mu.Unlock()
	a.setStateLocked(stateRunning)
	a.stopping.Store(false)

	a.serveMu.Lock()
	a.serveStartup = true
	a.serveStartErr = nil
	a.serveMu.Unlock()

	for _, srv := range a.servers {
		a.serveWg.Add(1)
		go a.runServer(runCtx, srv)
	}

	status := a.ReadyReport(ctx)

	// Close the startup window atomically with the ready flip so a Serve failure is either
	// reported by Start or (afterwards) flips readiness back to false - never lost.
	a.serveMu.Lock()
	a.serveStartup = false
	serveErr := a.serveStartErr
	if serveErr == nil && status.Ready {
		a.ready.Store(true)
	}
	a.serveMu.Unlock()

	if serveErr == nil && status.Ready {
		return nil
	}
	_ = a.teardownLocked(stopCtx, false)
	if serveErr != nil {
		return errors.Wrap(errors.CodeUnavailable, "server failed before the app became ready", serveErr)
	}
	return errors.New(errors.CodeUnavailable, "app failed initial readiness check")
}

// runServer runs one Server until runCtx is cancelled. Serve failures during the Start
// readiness window fail Start; later failures (outside Shutdown) are logged through the
// telemetry logger and mark the App not ready.
func (a *App) runServer(runCtx context.Context, srv *server.Server) {
	defer a.serveWg.Done()
	err := srv.Serve(runCtx)
	if err == nil || a.stopping.Load() {
		return
	}
	a.serveMu.Lock()
	if a.serveStartup {
		if a.serveStartErr == nil {
			a.serveStartErr = err
		}
		a.serveMu.Unlock()
		return
	}
	a.ready.Store(false)
	a.serveMu.Unlock()

	if a.telemetry != nil {
		if logger := a.telemetry.Logger(); logger != nil {
			logger.Error("argos: server stopped serving; app marked not ready",
				"app", a.name, "error", err.Error())
		}
	}
}

// optionError reports errors collected while applying Options in New.
func (a *App) optionError() error {
	switch len(a.optErrs) {
	case 0:
		return nil
	case 1:
		return errors.From(a.optErrs[0])
	}
	msgs := make([]string, 0, len(a.optErrs))
	for _, e := range a.optErrs {
		msgs = append(msgs, e.Error())
	}
	first := errors.From(a.optErrs[0])
	return errors.Newf(first.Code, "invalid app options: %s", strings.Join(msgs, "; ")).WithCause(first)
}

func configPrefix(desc *plugin.Descriptor) string {
	if desc.ConfigPrefix != "" {
		return desc.ConfigPrefix
	}
	return string(desc.Ref.Kind) + "." + desc.Ref.Name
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
//
// Plugins receive a live-view config.Decoder that reads the candidate snapshot during
// Reload and transparently follows the committed Store afterwards (matching the handle
// supplied at Start). Reload uses best-effort semantics: if any plugin's Reload fails,
// the Store commit is aborted and the error is returned, while plugins that already
// applied earlier in topological order are not automatically rolled back.
//
// Reload is serialized with Start and Shutdown; it fails fast with CodeFailedPrecondition
// if the App has not been started or once the App is shutting down or shut down. prepare
// and plugin Reload hooks must not call back into Start/Shutdown/Reload of the same App.
func (a *App) Reload(ctx context.Context, prepare func(draft *config.Store) error) error {
	if lifecycleState(a.stateFlag.Load()) == stateStopped || a.stopping.Load() {
		return errAppStopped()
	}
	a.lifecycleMu.Lock()
	defer a.lifecycleMu.Unlock()
	switch a.state {
	case stateNew:
		return errors.New(errors.CodeFailedPrecondition, "app is not started").
			WithRemediation("Call App.Start before App.Reload.")
	case stateStopped:
		return errAppStopped()
	}

	return a.config.Reload(ctx, prepare, func(reloadCtx context.Context, changed []string, next *config.Store) error {
		a.mu.RLock()
		order := append([]*plugin.Descriptor(nil), a.order...)
		a.mu.RUnlock()

		for _, desc := range order {
			inst, ok := a.Resolve(desc.Ref)
			if !ok {
				continue
			}
			prefix := strings.Trim(strings.ToLower(strings.TrimSpace(configPrefix(desc))), ".")
			if !slices.ContainsFunc(changed, func(path string) bool { return path == prefix || strings.HasPrefix(path, prefix+".") }) {
				continue
			}
			if rl, ok := inst.(plugin.Reloader); ok {
				if err := rl.Reload(reloadCtx, next.Sub(configPrefix(desc))); err != nil {
					return errors.From(err)
				}
			}
		}
		return a.reconcileFilters(reloadCtx, next)
	})
}

func errAppStopped() error {
	return errors.New(errors.CodeFailedPrecondition, "app is shutting down or has been shut down").
		WithRemediation("Reload configuration only on a running App.")
}

// Shutdown executes the full 7-step graceful shutdown sequence:
// MarkNotReady -> Deregister -> PreDrainWait -> StopAccept & DrainInFlight (bounded by DrainTimeout)
// -> Reverse DAG Drain -> Close managed clients -> Stop filters & plugins -> Flush & Shutdown Telemetry.
//
// Shutdown is serialized with Start and Reload. On an App that was never started (or whose
// Start rolled back) or that is already shut down, Shutdown is a no-op returning nil: plugins
// are not stopped twice and telemetry is not shut down again. Waiting for Server.Serve to
// return shares the drain budget; on expiry CodeDeadlineExceeded is recorded and the remaining
// steps (plugin Stop, telemetry Flush/Shutdown) still run.
func (a *App) Shutdown(ctx context.Context) error {
	a.lifecycleMu.Lock()
	defer a.lifecycleMu.Unlock()
	if a.state != stateRunning {
		return nil
	}
	return a.teardownLocked(ctx, true)
}

// teardownLocked tears down a running App; graceful additionally runs the deregister hook
// and pre-drain wait (skipped when Start itself fails). Caller holds lifecycleMu.
func (a *App) teardownLocked(ctx context.Context, graceful bool) error {
	a.stopping.Store(true)
	a.setStateLocked(stateStopped)

	// 1. MarkNotReady
	a.ready.Store(false)

	var (
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = errors.From(err)
			}
			errMu.Unlock()
		}
	}

	if graceful {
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
				recordErr(ctx.Err())
			}
		}
	}

	// 4. StopAccept & DrainInFlight across all servers concurrently
	drainCtx := ctx
	var cancelDrain context.CancelFunc
	if a.drainTimeout > 0 {
		drainCtx, cancelDrain = context.WithTimeout(ctx, a.drainTimeout)
	}
	if len(a.servers) == 1 {
		recordErr(a.servers[0].Drain(drainCtx))
	} else if len(a.servers) > 1 {
		var drainWg sync.WaitGroup
		drainWg.Add(len(a.servers))
		for _, srv := range a.servers {
			s := srv
			go func() {
				defer drainWg.Done()
				recordErr(s.Drain(drainCtx))
			}()
		}
		drainWg.Wait()
	}
	a.mu.Lock()
	if a.cancelRun != nil {
		a.cancelRun()
		a.cancelRun = nil
	}
	order := append([]*plugin.Descriptor(nil), a.order...)
	a.mu.Unlock()

	// Wait for Serve goroutines within the shared drain budget.
	served := make(chan struct{})
	go func() {
		a.serveWg.Wait()
		close(served)
	}()
	select {
	case <-served:
	default:
		select {
		case <-served:
		case <-drainCtx.Done():
			recordErr(errors.Wrap(errors.CodeDeadlineExceeded,
				"timed out waiting for servers to stop serving", drainCtx.Err()))
		}
	}

	// Drain dependents first, while outbound clients and filters still work.
	// Startup rollback only stops resources; it never runs graceful hooks.
	if graceful {
		for i := len(order) - 1; i >= 0; i-- {
			if drainCtx.Err() != nil {
				break
			}
			inst, _ := a.Resolve(order[i].Ref)
			dr, ok := inst.(plugin.Drainer)
			if !ok {
				continue
			}
			if srv, ok := inst.(*server.Server); ok && slices.Contains(a.servers, srv) {
				continue // already drained via WithServers
			}
			recordErr(dr.Drain(drainCtx))
		}
		recordErr(drainCtx.Err())
	}
	if cancelDrain != nil {
		cancelDrain()
	}

	for c := range a.managedClients {
		recordErr(c.Close(ctx))
	}

	// Stop factory-created filter instances before their backing plugins shut down.
	a.stopFactoryFilters(ctx)

	// 5. Reverse DAG Stop (deferring the active telemetry Provider until Steps 6 & 7)
	for i := len(order) - 1; i >= 0; i-- {
		desc := order[i]
		inst, ok := a.Resolve(desc.Ref)
		if !ok || sameRuntimeInstance(inst, a.telemetry) {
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

func sameRuntimeInstance(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if va.Type().Comparable() {
		return a == b
	}
	switch va.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return va.Pointer() == vb.Pointer()
	default:
		return false
	}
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
	packetsCopy := clonePacketFilterSpecs(a.effectivePacketFilter)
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
			DependsOn: slices.Clone(desc.DependsOn),
		}
		if inst, ok := a.Resolve(desc.Ref); ok {
			if insp, ok := inst.(plugin.Inspector); ok {
				pm.Details = insp.Inspect()
			}
		}
		m.Plugins = append(m.Plugins, pm)
	}
	m.Contracts = mergeServerContracts(a.servers, a.version)
	return m
}

func mergeServerContracts(servers []*server.Server, version string) *contract.Document {
	if len(servers) == 0 {
		return nil
	}
	if len(servers) == 1 {
		if servers[0] != nil && servers[0].Contracts() != nil {
			return servers[0].Contracts().Document(version)
		}
		return nil
	}
	byService := make(map[string]*contract.Service)
	seenOps := make(map[string]struct{})
	var svcNames []string
	hasAny := false
	for _, srv := range servers {
		if srv == nil || srv.Contracts() == nil {
			continue
		}
		hasAny = true
		for _, spec := range srv.Contracts().Operations() {
			if spec == nil || spec.Operation == nil {
				continue
			}
			full := spec.Operation.FullMethod()
			if _, dup := seenOps[full]; dup {
				continue
			}
			seenOps[full] = struct{}{}
			svcName := strings.Trim(strings.TrimSpace(spec.Operation.Service), "/")
			svc, ok := byService[svcName]
			if !ok {
				svc = &contract.Service{Name: svcName}
				byService[svcName] = svc
				svcNames = append(svcNames, svcName)
			}
			svc.Operations = append(svc.Operations, spec.Operation.Clone())
		}
	}
	if !hasAny {
		return nil
	}
	sort.Strings(svcNames)
	doc := &contract.Document{Version: version}
	for _, name := range svcNames {
		svc := byService[name]
		sort.Slice(svc.Operations, func(i, j int) bool {
			return svc.Operations[i].FullMethod() < svc.Operations[j].FullMethod()
		})
		doc.Services = append(doc.Services, svc)
	}
	return doc
}

// collectTargetDescriptors resolves the descriptors to instantiate. Prebound instances
// (WithPluginInstance) take precedence over Catalog descriptors sharing the same Ref.
// When WithEnabledPlugins is called, only allow-listed refs (plus explicit WithPluginInstance
// and WithPluginDescriptors additions) and their transitive DependsOn dependencies are
// instantiated; otherwise every descriptor in the Catalog plus all prebound instances run.
func (a *App) collectTargetDescriptors() ([]*plugin.Descriptor, error) {
	resolve := func(ref plugin.Ref) (*plugin.Descriptor, bool) {
		if inst, ok := a.prebound[ref]; ok {
			return a.preboundDescriptor(ref, inst), true
		}
		return a.catalog.Get(ref)
	}

	if !a.hasAllowList {
		catList := a.catalog.List()
		all := make([]*plugin.Descriptor, 0, len(catList)+len(a.preboundOrder))
		present := make(map[plugin.Ref]struct{}, len(catList)+len(a.preboundOrder))
		for _, d := range catList {
			if d == nil {
				continue
			}
			present[d.Ref] = struct{}{}
			if inst, overridden := a.prebound[d.Ref]; overridden {
				all = append(all, a.preboundDescriptor(d.Ref, inst))
			} else {
				all = append(all, d)
			}
		}
		for _, ref := range a.preboundOrder {
			if _, ok := present[ref]; ok {
				continue
			}
			present[ref] = struct{}{}
			all = append(all, a.preboundDescriptor(ref, a.prebound[ref]))
		}
		for _, d := range all {
			for _, dep := range d.DependsOn {
				if _, ok := present[dep]; !ok {
					return nil, errors.Newf(errors.CodeFailedPrecondition,
						"plugin %s requires missing dependency %s", d.Ref.String(), dep.String()).
						WithDomain(errors.DomainFramework).
						WithRemediation("Register " + dep.String() + " in Catalog or bind it with WithPluginInstance.")
				}
			}
		}
		return all, nil
	}

	roots := make([]plugin.Ref, 0, len(a.preboundOrder)+len(a.descRefs)+len(a.enabledRefs))
	roots = append(roots, a.preboundOrder...)
	roots = append(roots, a.descRefs...)
	roots = append(roots, a.enabledRefs...)

	seen := make(map[plugin.Ref]struct{}, len(roots))
	queue := make([]*plugin.Descriptor, 0, len(roots))
	var out []*plugin.Descriptor
	for _, ref := range roots {
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		desc, ok := resolve(ref)
		if !ok {
			return nil, errors.Newf(errors.CodeNotFound, "enabled plugin %s not found in catalog", ref.String()).
				WithDomain(errors.DomainFramework).
				WithRemediation("Register the plugin descriptor in Catalog or remove it from enabled plugins.")
		}
		out = append(out, desc)
		queue = append(queue, desc)
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, dep := range cur.DependsOn {
			if _, ok := seen[dep]; ok {
				continue
			}
			seen[dep] = struct{}{}
			desc, ok := resolve(dep)
			if !ok {
				return nil, errors.Newf(errors.CodeFailedPrecondition,
					"enabled plugin %s requires missing dependency %s", cur.Ref.String(), dep.String()).
					WithDomain(errors.DomainFramework).
					WithRemediation("Register " + dep.String() + " in Catalog or bind it with WithPluginInstance.")
			}
			out = append(out, desc)
			queue = append(queue, desc)
		}
	}
	return out, nil
}

// preboundDescriptor builds a cloned descriptor for a prebound instance, keeping static metadata
// of a same-Ref Catalog descriptor (if any) without mutating the Catalog's Descriptor struct.
func (a *App) preboundDescriptor(ref plugin.Ref, inst plugin.Instance) *plugin.Descriptor {
	var desc plugin.Descriptor
	if base, ok := a.catalog.Get(ref); ok && base != nil {
		desc = *base
	} else {
		desc.Ref = ref
	}
	if deps := a.preboundDeps[ref]; len(deps) > 0 {
		desc.DependsOn = slices.Clone(deps)
	} else {
		desc.DependsOn = slices.Clone(desc.DependsOn)
	}
	desc.New = func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
		return inst, nil
	}
	return &desc
}
