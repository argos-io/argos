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
