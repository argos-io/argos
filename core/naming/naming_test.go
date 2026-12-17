package naming_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
)

type stubRegistry struct {
	eps []naming.Endpoint
	err error
}

func (s stubRegistry) Resolve(context.Context, string) ([]naming.Endpoint, error) {
	return s.eps, s.err
}

func (s stubRegistry) Watch(context.Context, string) (<-chan naming.Event, error) {
	return nil, nil
}

type watchCountingRegistry struct {
	resolves atomic.Int32
	watches  atomic.Int32
	watchCtx atomic.Pointer[context.Context]
	ch       chan naming.Event
	fallback []naming.Endpoint
}

func (w *watchCountingRegistry) Resolve(context.Context, string) ([]naming.Endpoint, error) {
	w.resolves.Add(1)
	return w.fallback, nil
}

func (w *watchCountingRegistry) Watch(ctx context.Context, _ string) (<-chan naming.Event, error) {
	w.watches.Add(1)
	w.watchCtx.Store(&ctx)
	return w.ch, nil
}

type zoneRouter struct{ zone string }

func (z zoneRouter) Route(_ context.Context, _ message.Metadata, eps []naming.Endpoint) ([]naming.Endpoint, error) {
	var out []naming.Endpoint
	for _, ep := range eps {
		if ep.Metadata["zone"] == z.zone {
			out = append(out, ep)
		}
	}
	return out, nil
}

func TestSelectorAndEndpointClone(t *testing.T) {
	t.Parallel()

	var nilSel *naming.Selector
	ep, err := nilSel.Select(t.Context(), "127.0.0.1:8080", nil)
	if err != nil || ep.Address != "127.0.0.1:8080" {
		t.Fatalf("nil Selector fallback failed: %+v err=%v", ep, err)
	}

	orig := naming.Endpoint{Address: "10.0.0.1:80", Metadata: map[string]string{"zone": "a"}}
	cloned := orig.Clone()
	cloned.Metadata["zone"] = "b"
	if orig.Metadata["zone"] != "a" {
		t.Fatalf("Endpoint.Clone shared Metadata map")
	}

	sel := &naming.Selector{
		Registry: stubRegistry{eps: []naming.Endpoint{
			{Address: "10.0.0.1:80", Metadata: map[string]string{"zone": "a"}},
			{Address: "10.0.0.2:80", Metadata: map[string]string{"zone": "b"}},
		}},
		Routers: []naming.Router{nil, zoneRouter{zone: "b"}},
	}
	picked, err := sel.Select(t.Context(), "svc", nil)
	if err != nil || picked.Address != "10.0.0.2:80" {
		t.Fatalf("unexpected picked endpoint: %+v err=%v", picked, err)
	}

	emptySel := &naming.Selector{
		Registry: stubRegistry{eps: nil},
	}
	if _, err := emptySel.Select(t.Context(), "svc", nil); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("expected CodeUnavailable on empty endpoints, got %v", err)
	}
}

func TestSelectorWatchCacheAndClose(t *testing.T) {
	t.Parallel()

	ch := make(chan naming.Event, 4)
	ch <- naming.Event{Endpoints: []naming.Endpoint{{ID: "ep1", Address: "10.0.0.1:8080"}}}
	reg := &watchCountingRegistry{
		ch:       ch,
		fallback: []naming.Endpoint{{ID: "fb", Address: "10.0.0.9:8080"}},
	}
	sel := &naming.Selector{Registry: reg}

	// Repeated Select calls use Watch snapshot with zero Resolve network calls.
	for range 5 {
		ep, err := sel.Select(t.Context(), "orders", nil)
		if err != nil || ep.Address != "10.0.0.1:8080" {
			t.Fatalf("expected cached 10.0.0.1:8080, got %+v err=%v", ep, err)
		}
	}
	if reg.watches.Load() != 1 || reg.resolves.Load() != 0 {
		t.Fatalf("expected 1 Watch and 0 Resolve calls, got watches=%d resolves=%d", reg.watches.Load(), reg.resolves.Load())
	}

	// Pushing a new Watch event updates the cached snapshot immediately.
	ch <- naming.Event{Endpoints: []naming.Endpoint{{ID: "ep2", Address: "10.0.0.2:8080"}}}
	ep, err := sel.Select(t.Context(), "orders", nil)
	if err != nil || ep.Address != "10.0.0.2:8080" {
		t.Fatalf("expected updated 10.0.0.2:8080, got %+v err=%v", ep, err)
	}

	// Closing Selector cancels the watch context and falls back to Resolve if called again.
	if err := sel.Close(); err != nil {
		t.Fatalf("Selector.Close: %v", err)
	}
	if wCtx := reg.watchCtx.Load(); wCtx == nil || (*wCtx).Err() == nil {
		t.Fatal("expected Selector.Close to cancel active Watch context")
	}
	epAfterClose, err := sel.Select(t.Context(), "orders", nil)
	if err != nil || epAfterClose.Address != "10.0.0.9:8080" {
		t.Fatalf("expected fallback Resolve after Close, got %+v err=%v", epAfterClose, err)
	}
}
