// Package dns implements a zero-dependency naming.Registry resolving
// host:port targets via net.Resolver (or an injectable LookupHost hook) with
// sorted deterministic snapshots and periodic Watch updates.
package dns

import (
	"context"
	"net"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
)

// LookupFunc resolves a hostname into IP/address strings.
type LookupFunc func(ctx context.Context, host string) ([]string, error)

// Option configures a DNS Registry.
type Option func(*Registry)

// WithRefreshInterval sets the polling interval used by Watch (default 30s).
func WithRefreshInterval(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.refreshInterval = d
		}
	}
}

// WithDefaultPort sets the fallback port when target omits ":port".
func WithDefaultPort(port string) Option {
	return func(r *Registry) {
		r.defaultPort = port
	}
}

// WithLookupFunc overrides net.DefaultResolver.LookupHost (useful for tests).
func WithLookupFunc(fn LookupFunc) Option {
	return func(r *Registry) {
		if fn != nil {
			r.lookup = fn
		}
	}
}

// Registry implements naming.Registry over DNS lookups.
type Registry struct {
	refreshInterval time.Duration
	defaultPort     string
	lookup          LookupFunc
}

var _ naming.Registry = (*Registry)(nil)

// NewRegistry constructs a DNS naming.Registry.
func NewRegistry(opts ...Option) *Registry {
	r := &Registry{
		refreshInterval: 30 * time.Second,
		lookup:          net.DefaultResolver.LookupHost,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

func (r *Registry) Resolve(ctx context.Context, target string) ([]naming.Endpoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	host, port := r.splitTarget(target)
	if host == "" || strings.ContainsAny(host, "[]") {
		return nil, errors.New(errors.CodeInvalidArgument, "DNS target host cannot be empty or contain unparsed brackets")
	}

	if ip := net.ParseIP(host); ip != nil {
		addr := formatAddr(host, port)
		return []naming.Endpoint{{ID: addr, Address: addr, Weight: 1}}, nil
	}

	addrs, err := r.lookup(ctx, host)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "DNS lookup failed for "+host, err).WithRetryable(true)
	}
	eps := buildEndpoints(addrs, port)
	if len(eps) == 0 {
		return nil, errors.Newf(errors.CodeUnavailable, "DNS lookup for %s returned zero addresses", host).WithRetryable(true)
	}
	return eps, nil
}

func (r *Registry) Watch(ctx context.Context, target string) (<-chan naming.Event, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	initial, err := r.Resolve(ctx, target)
	if err != nil {
		return nil, err
	}

	ch := make(chan naming.Event, 4)
	ch <- naming.Event{Endpoints: initial}
	lastAddrs := endpointAddrs(initial)

	go func() {
		defer close(ch)
		ticker := time.NewTicker(r.refreshInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				nextEps, err := r.Resolve(ctx, target)
				if err != nil {
					continue
				}
				nextAddrs := endpointAddrs(nextEps)
				if slices.Equal(nextAddrs, lastAddrs) {
					continue
				}
				lastAddrs = nextAddrs
				select {
				case ch <- naming.Event{Endpoints: nextEps}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return ch, nil
}

func (r *Registry) splitTarget(target string) (string, string) {
	target = strings.TrimSpace(target)
	if strings.HasPrefix(target, "[") && strings.HasSuffix(target, "]") {
		return target[1 : len(target)-1], r.defaultPort
	}
	host, port, err := net.SplitHostPort(target)
	if err == nil {
		if port == "" {
			port = r.defaultPort
		}
		return host, port
	}
	return target, r.defaultPort
}

func formatAddr(host, port string) string {
	if port == "" {
		return host
	}
	return net.JoinHostPort(host, port)
}

func buildEndpoints(ips []string, port string) []naming.Endpoint {
	seen := make(map[string]struct{}, len(ips))
	var addrs []string
	for _, raw := range ips {
		if raw == "" {
			continue
		}
		a := formatAddr(raw, port)
		if _, dup := seen[a]; dup {
			continue
		}
		seen[a] = struct{}{}
		addrs = append(addrs, a)
	}
	sort.Strings(addrs)
	out := make([]naming.Endpoint, len(addrs))
	for i, a := range addrs {
		out[i] = naming.Endpoint{
			ID:      a,
			Address: a,
			Weight:  1,
		}
	}
	return out
}

func endpointAddrs(eps []naming.Endpoint) []string {
	out := make([]string, len(eps))
	for i, ep := range eps {
		out[i] = ep.Address
	}
	return out
}
