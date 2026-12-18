// Package plugin defines Argos compile-time static plugin Descriptors,
// stateless Catalogs, optional lifecycle interfaces, and Kahn DAG topological sorting.
package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
)

// Kind identifies the architectural slot of a plugin.
type Kind string

const (
	KindTransport    Kind = "transport"
	KindFramer       Kind = "framer"
	KindCodec        Kind = "codec"
	KindSerializer   Kind = "serializer"
	KindCompressor   Kind = "compressor"
	KindInterceptor  Kind = "interceptor"
	KindFilter       Kind = KindInterceptor
	KindRegistry     Kind = "registry"
	KindRouter       Kind = "router"
	KindLoadBalancer Kind = "loadbalancer"
	KindConfigSource Kind = "config_source"
	KindTelemetry    Kind = "telemetry"
	KindSecurity     Kind = "security"
	KindAdmin        Kind = "admin"
)

// Ref uniquely identifies a plugin Descriptor or Instance within an App container.
type Ref struct {
	Kind Kind   `json:"kind"`
	Name string `json:"name"`
}

// String returns the canonical "kind/name" identifier.
func (r Ref) String() string {
	return string(r.Kind) + "/" + r.Name
}

// Instance is an instantiated runtime plugin owned by a specific app.App.
type Instance any

// Resolver lets a plugin factory resolve upstream dependencies already constructed in the DAG.
type Resolver interface {
	Resolve(ref Ref) (Instance, bool)
	ResolveByKind(kind Kind) []Instance
}

// Factory creates an isolated plugin Instance from scoped configuration and resolved dependencies.
type Factory func(ctx context.Context, cfg config.Decoder, deps Resolver) (Instance, error)

// Descriptor holds immutable static metadata and factory constructor for a plugin.
type Descriptor struct {
	Ref          Ref             `json:"ref"`
	Version      string          `json:"version,omitempty"`
	Description  string          `json:"description,omitempty"`
	ConfigPrefix string          `json:"config_prefix,omitempty"`
	DependsOn    []Ref           `json:"depends_on,omitempty"`
	ConfigSchema json.RawMessage `json:"config_schema,omitempty"`
	New          Factory         `json:"-"`
}

// Optional lifecycle interfaces implemented by plugin instances as needed:
type Starter interface {
	Start(ctx context.Context) error
}
type ReadyChecker interface {
	Ready(ctx context.Context) error
}

// Reloader receives dynamic configuration updates from App.Reload.
// The supplied cfg Decoder reads the candidate snapshot during Reload and
// transparently becomes a live view of the committed Store once Reload finishes.
// Reload uses best-effort semantics: returning an error aborts the Store commit,
// but plugins that already succeeded earlier in the reload order are not rolled back.
type Reloader interface {
	Reload(ctx context.Context, cfg config.Decoder) error
}

// Drainer is automatically called on graceful App shutdown in reverse dependency
// order, before managed clients, factory filters or dependencies are stopped.
// Stop accepting work and finish outstanding jobs; respect ctx and leave resource
// release to Stop. Do not re-enter the App lifecycle from this callback.
type Drainer interface {
	Drain(ctx context.Context) error
}

type Stopper interface {
	Stop(ctx context.Context) error
}
type Inspector interface{ Inspect() any }

// Optional plugin-level Filter integration interfaces (instances owned strictly by *app.App):
type FilterProvider interface{ Filters() []pipeline.FilterSpec }
type FilterFactory interface {
	NewFilter(ctx context.Context, cfg config.Decoder) (pipeline.Interceptor, error)
}
type PacketFilterProvider interface {
	PacketFilters() []transport.PacketFilterSpec
}
type PacketFilterFactory interface {
	NewPacketFilter(ctx context.Context, cfg config.Decoder) (transport.PacketFilter, error)
}

// Catalog stores immutable plugin Descriptors (no runtime mutable instances).
type Catalog struct {
	mu    sync.RWMutex
	items map[Ref]*Descriptor
}

// NewCatalog creates an empty stateless plugin Catalog.
func NewCatalog() *Catalog {
	return &Catalog{
		items: make(map[Ref]*Descriptor),
	}
}

// Register adds a Descriptor to the Catalog.
func (c *Catalog) Register(desc *Descriptor) error {
	if c == nil {
		return errors.New(errors.CodeInvalidArgument, "catalog cannot be nil")
	}
	if desc == nil || desc.Ref.Kind == "" || desc.Ref.Name == "" {
		return errors.New(errors.CodeInvalidArgument, "plugin descriptor must have non-empty Kind and Name")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.items[desc.Ref]; exists {
		return errors.Newf(errors.CodeAlreadyExists, "plugin %s already registered in catalog", desc.Ref.String())
	}
	c.items[desc.Ref] = desc.clone()
	return nil
}

// clone returns a deep copy of d so callers can never mutate Catalog-owned metadata.
func (d *Descriptor) clone() *Descriptor {
	cp := *d
	cp.DependsOn = slices.Clone(d.DependsOn)
	cp.ConfigSchema = slices.Clone(d.ConfigSchema)
	return &cp
}

// Get retrieves a defensive copy of the Descriptor registered under ref.
func (c *Catalog) Get(ref Ref) (*Descriptor, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	d, ok := c.items[ref]
	if !ok {
		return nil, false
	}
	return d.clone(), true
}

// List returns defensive copies of all registered Descriptors sorted deterministically by Ref.
func (c *Catalog) List() []*Descriptor {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*Descriptor, 0, len(c.items))
	for _, d := range c.items {
		out = append(out, d.clone())
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Ref.String() < out[j].Ref.String()
	})
	return out
}

// Clone creates an independent copy of the Catalog.
func (c *Catalog) Clone() *Catalog {
	cp := NewCatalog()
	for _, d := range c.List() {
		_ = cp.Register(d)
	}
	return cp
}

// TopoSort sorts Descriptors in valid dependency initialization order (dependencies before dependents)
// using Kahn's algorithm with deterministic lexicographical ordering, and reports missing deps or exact cycles.
func TopoSort(descriptors []*Descriptor) ([]*Descriptor, error) {
	byRef := make(map[Ref]*Descriptor, len(descriptors))
	for _, d := range descriptors {
		if d == nil {
			continue
		}
		if _, dup := byRef[d.Ref]; dup {
			return nil, errors.Newf(errors.CodeAlreadyExists, "duplicate plugin descriptor %s", d.Ref.String())
		}
		byRef[d.Ref] = d
	}

	inDegree := make(map[Ref]int, len(byRef))
	dependents := make(map[Ref][]Ref, len(byRef))

	for ref, d := range byRef {
		if _, exists := inDegree[ref]; !exists {
			inDegree[ref] = 0
		}
		seenDeps := make(map[Ref]struct{})
		for _, dep := range d.DependsOn {
			if dep == ref {
				return nil, errors.Newf(errors.CodeFailedPrecondition,
					"plugin dependency cycle detected: %s -> %s", ref.String(), dep.String()).
					WithRemediation("Remove self-dependency from plugin Descriptor.DependsOn.")
			}
			if _, ok := byRef[dep]; !ok {
				return nil, errors.Newf(errors.CodeNotFound,
					"plugin %s depends on missing plugin %s", ref.String(), dep.String()).
					WithRemediation("Register or enable the missing dependency plugin in Catalog/App.")
			}
			if _, dup := seenDeps[dep]; dup {
				continue
			}
			seenDeps[dep] = struct{}{}
			inDegree[ref]++
			dependents[dep] = append(dependents[dep], ref)
		}
	}

	var queue []Ref
	for ref, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, ref)
		}
	}
	sort.Slice(queue, func(i, j int) bool { return queue[i].String() < queue[j].String() })

	sorted := make([]*Descriptor, 0, len(byRef))
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		sorted = append(sorted, byRef[cur])

		nexts := dependents[cur]
		for _, nxt := range nexts {
			inDegree[nxt]--
			if inDegree[nxt] == 0 {
				queue = append(queue, nxt)
			}
		}
		sort.Slice(queue, func(i, j int) bool { return queue[i].String() < queue[j].String() })
	}

	if len(sorted) != len(byRef) {
		cycle := findCyclePath(byRef)
		return nil, errors.Newf(errors.CodeFailedPrecondition,
			"plugin dependency cycle detected: %s", strings.Join(cycle, " -> ")).
			WithRemediation("Break the circular DependsOn edge among plugins.")
	}
	return sorted, nil
}

func findCyclePath(byRef map[Ref]*Descriptor) []string {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[Ref]int, len(byRef))
	var stack []Ref
	var refs []Ref
	for ref := range byRef {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].String() < refs[j].String() })

	var dfs func(cur Ref) []string
	dfs = func(cur Ref) []string {
		state[cur] = visiting
		stack = append(stack, cur)
		deps := append([]Ref(nil), byRef[cur].DependsOn...)
		sort.Slice(deps, func(i, j int) bool { return deps[i].String() < deps[j].String() })
		for _, dep := range deps {
			switch state[dep] {
			case visiting:
				var cycle []string
				idx := 0
				for i, s := range stack {
					if s == dep {
						idx = i
						break
					}
				}
				for _, s := range stack[idx:] {
					cycle = append(cycle, s.String())
				}
				cycle = append(cycle, dep.String())
				return cycle
			case unvisited:
				if c := dfs(dep); len(c) > 0 {
					return c
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[cur] = visited
		return nil
	}

	for _, r := range refs {
		if state[r] == unvisited {
			if c := dfs(r); len(c) > 0 {
				return c
			}
		}
	}
	return []string{fmt.Sprintf("%d plugins in cycle", len(byRef))}
}
