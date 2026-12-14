package static_test

import (
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/std/naming/static"
)

func TestStaticRegistryRoundRobinAndP2CEWMA(t *testing.T) {
	t.Parallel()

	eps := []naming.Endpoint{
		{ID: "ep-fast", Address: "10.0.0.1:8080"},
		{ID: "ep-bad", Address: "10.0.0.2:8080"},
	}
	reg := static.NewRegistry(map[string][]naming.Endpoint{"order.svc": eps})
	resolved, err := reg.Resolve(t.Context(), "order.svc")
	if err != nil || len(resolved) != 2 {
		t.Fatalf("Resolve failed: %v %+v", err, resolved)
	}

	rr := &static.RoundRobin{}
	e1, _ := rr.Pick(t.Context(), nil, resolved)
	e2, _ := rr.Pick(t.Context(), nil, resolved)
	if e1.ID == e2.ID {
		t.Fatalf("RoundRobin should alternate endpoints, got %s twice", e1.ID)
	}

	lb := static.NewP2CEWMA()
	for range 10 {
		lb.Report(naming.Feedback{Endpoint: eps[0], Latency: 2 * time.Millisecond})
		lb.Report(naming.Feedback{Endpoint: eps[1], Latency: 100 * time.Millisecond, Err: errors.New(errors.CodeUnavailable, "fail"), Retryable: true})
	}
	for range 10 {
		picked, err := lb.Pick(t.Context(), message.Metadata{}, resolved)
		if err != nil {
			t.Fatalf("Pick failed: %v", err)
		}
		if picked.ID != "ep-fast" {
			t.Fatalf("P2C-EWMA should avoid degraded endpoint, picked %s", picked.ID)
		}
	}
}

func TestMetadataRouterAndConsistentHash(t *testing.T) {
	t.Parallel()

	eps := []naming.Endpoint{
		{ID: "stable-1", Address: "10.0.0.1:8080", Metadata: map[string]string{"track": "stable"}},
		{ID: "stable-2", Address: "10.0.0.2:8080", Metadata: map[string]string{"track": "stable"}},
		{ID: "canary-1", Address: "10.0.0.3:8080", Metadata: map[string]string{"track": "canary", "canary": "true"}},
	}

	router := static.NewMetadataRouter(
		static.RouteRule{Header: "x-canary", MatchValue: "true", EndpointLabel: "canary", EndpointValue: "true"},
		static.RouteRule{Header: "x-region", EndpointLabel: "region", FallbackToAll: true},
	)

	// Canary header isolates to canary-1
	canaryOut, err := router.Route(t.Context(), message.Metadata{"x-canary": []string{"true"}}, eps)
	if err != nil || len(canaryOut) != 1 || canaryOut[0].ID != "canary-1" {
		t.Fatalf("canary route mismatch: %+v err=%v", canaryOut, err)
	}

	// Unmatched region falls back cleanly because FallbackToAll=true
	fbOut, err := router.Route(t.Context(), message.Metadata{"x-region": []string{"us-west"}}, eps)
	if err != nil || len(fbOut) != len(eps) {
		t.Fatalf("expected FallbackToAll to preserve all endpoints, got %+v err=%v", fbOut, err)
	}

	// Strict no-fallback returns Unavailable when unmatched
	strictRouter := static.NewMetadataRouter(static.RouteRule{
		Header: "x-canary", MatchValue: "only", EndpointLabel: "missing", EndpointValue: "yes",
	})
	if _, err := strictRouter.Route(t.Context(), message.Metadata{"x-canary": []string{"only"}}, eps); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("expected CodeUnavailable when no endpoints match strict rule, got %v", err)
	}

	// ConsistentHash stickiness for same session key & distribution across keys
	ch := static.NewConsistentHash("x-session-id", 64)
	first, err := ch.Pick(t.Context(), message.Metadata{"x-session-id": []string{"user-42"}}, eps)
	if err != nil {
		t.Fatalf("ConsistentHash Pick failed: %v", err)
	}
	for range 10 {
		again, err := ch.Pick(t.Context(), message.Metadata{"x-session-id": []string{"user-42"}}, eps)
		if err != nil || again.ID != first.ID {
			t.Fatalf("ConsistentHash broke stickiness: got %s want %s err=%v", again.ID, first.ID, err)
		}
	}
	seen := make(map[string]bool)
	for i := range 20 {
		p, err := ch.Pick(t.Context(), message.Metadata{"x-session-id": []string{"tenant-" + string(rune('a'+i))}}, eps)
		if err != nil {
			t.Fatal(err)
		}
		seen[p.ID] = true
	}
	if len(seen) < 2 {
		t.Fatalf("expected ConsistentHash to distribute keys across endpoints, saw %+v", seen)
	}
}

