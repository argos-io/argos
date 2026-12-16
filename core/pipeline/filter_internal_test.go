package pipeline

import (
	"fmt"
	"testing"

	"github.com/argos-io/argos/core/contract"
)

func TestFilterChainCacheIsBoundedForUnresolvedCalls(t *testing.T) {
	t.Parallel()
	chain := NewFilterChain(FilterSpec{
		Name:        "noop",
		Stages:      []Stage{StageServer},
		Interceptor: FuncInterceptor{},
	})

	// Unresolved calls (no contract Operation) must never populate the cache,
	// regardless of how many distinct peer-supplied method names are seen.
	for i := range 10_000 {
		got := chain.Resolve(CallInfo{Stage: StageServer, Service: "svc", Method: fmt.Sprintf("m%d", i)})
		if len(got) != 1 {
			t.Fatalf("Resolve() matched %d interceptors, want 1", len(got))
		}
	}
	if n := chain.snap.Load().cacheSize.Load(); n != 0 {
		t.Fatalf("cache size after unresolved calls = %d, want 0", n)
	}

	// Resolved calls are cached but hard-capped.
	for i := range maxFilterCacheEntries + 100 {
		op := &contract.Operation{Service: "svc", Name: fmt.Sprintf("op%d", i)}
		chain.Resolve(CallInfo{Stage: StageServer, Service: "svc", Method: op.Name, Operation: op})
	}
	if n := chain.snap.Load().cacheSize.Load(); n != maxFilterCacheEntries {
		t.Fatalf("cache size = %d, want cap %d", n, maxFilterCacheEntries)
	}
}
