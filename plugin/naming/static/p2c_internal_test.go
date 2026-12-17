package static

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
)

func TestP2CEWMAPenaltyDecaysSoFailedEndpointIsProbedAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		bad := naming.Endpoint{ID: "bad", Address: "10.0.0.2:80"}
		good := naming.Endpoint{ID: "good", Address: "10.0.0.1:80"}
		eps := []naming.Endpoint{good, bad}
		p := NewP2CEWMA()
		for range 10 {
			p.Report(naming.Feedback{Endpoint: bad, Latency: time.Millisecond, Err: errors.New(errors.CodeUnavailable, "down")})
			p.Report(naming.Feedback{Endpoint: good, Latency: 3 * time.Millisecond})
		}
		for range 100 {
			ep, err := p.Pick(t.Context(), nil, eps)
			if err != nil {
				t.Fatal(err)
			}
			if ep.ID == "bad" {
				t.Fatal("freshly failed endpoint must be avoided")
			}
		}

		cost := func(ep naming.Endpoint) float64 {
			p.mu.Lock()
			defer p.mu.Unlock()
			return p.costLocked(ep, time.Now())
		}
		before := cost(bad)
		if before < 5*p2cNeutralNS {
			t.Fatalf("expected a large penalty after failures, cost=%v", before)
		}

		// Without new feedback the penalty decays toward the neutral baseline.
		time.Sleep(2 * time.Minute)
		after := cost(bad)
		if after > 1.01*p2cNeutralNS {
			t.Fatalf("penalty did not decay: before=%v after=%v", before, after)
		}
		// The previously failed endpoint now competes on equal footing with a
		// slower healthy one and gets picked again.
		slow := naming.Endpoint{ID: "slow", Address: "10.0.0.3:80"}
		p.Report(naming.Feedback{Endpoint: slow, Latency: 50 * time.Millisecond})
		picked := false
		for range 200 {
			ep, err := p.Pick(t.Context(), nil, []naming.Endpoint{slow, bad})
			if err != nil {
				t.Fatal(err)
			}
			if ep.ID == "bad" {
				picked = true
				break
			}
		}
		if !picked {
			t.Fatal("decayed endpoint was never probed again")
		}
	})
}

func TestP2CEWMAPrunesStatsForVanishedEndpoints(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := NewP2CEWMA(WithStatsTTL(time.Minute))
		live := naming.Endpoint{ID: "live"}
		for i := range 50 {
			p.Report(naming.Feedback{Endpoint: naming.Endpoint{ID: "gone-" + string(rune('a'+i%26)) + string(rune('a'+i/26))}, Latency: time.Millisecond})
		}
		p.mu.Lock()
		n := len(p.stats)
		p.mu.Unlock()
		if n != 50 {
			t.Fatalf("stats=%d want 50", n)
		}

		// Keep "live" fresh while the others stop receiving feedback.
		for range 6 {
			time.Sleep(15 * time.Second)
			p.Report(naming.Feedback{Endpoint: live, Latency: time.Millisecond})
		}
		if _, err := p.Pick(t.Context(), nil, []naming.Endpoint{live, {ID: "other"}}); err != nil {
			t.Fatal(err)
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.stats) != 1 || p.stats["live"] == nil {
			t.Fatalf("expected only live stats to remain, got %d entries", len(p.stats))
		}
	})
}

func TestP2CEWMAZeroValueUsable(t *testing.T) {
	t.Parallel()
	var p P2CEWMA
	ep := naming.Endpoint{ID: "a"}
	p.Report(naming.Feedback{Endpoint: ep, Latency: time.Millisecond})
	if _, err := p.Pick(t.Context(), nil, []naming.Endpoint{ep, {ID: "b"}}); err != nil {
		t.Fatal(err)
	}
}

func TestP2CEWMAIgnoresCanceledAnd4xxButPenalizes5xx(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := NewP2CEWMA()
		ep := naming.Endpoint{ID: "ep-1", Address: "10.0.0.1:8080"}

		// Caller cancellations must be completely ignored (not even creating stats).
		p.Report(naming.Feedback{Endpoint: ep, Latency: 50 * time.Millisecond, Err: context.Canceled})
		p.Report(naming.Feedback{Endpoint: ep, Latency: 50 * time.Millisecond, Err: errors.New(errors.CodeCanceled, "caller canceled")})
		p.mu.Lock()
		_, hasStats := p.stats["ep-1"]
		p.mu.Unlock()
		if hasStats {
			t.Fatalf("expected caller cancellations to be ignored by P2CEWMA.Report")
		}

		// Client 4xx errors must record latency but NOT count toward errorRate.
		for _, clientErr := range []error{
			errors.New(errors.CodeInvalidArgument, "bad input"),
			errors.New(errors.CodeNotFound, "missing"),
			errors.New(errors.CodePermissionDenied, "denied"),
			errors.New(errors.CodeUnauthenticated, "no token"),
		} {
			p.Report(naming.Feedback{Endpoint: ep, Latency: time.Millisecond, Err: clientErr})
		}
		p.mu.Lock()
		errRateAfter4xx := p.stats["ep-1"].errorRate
		p.mu.Unlock()
		if errRateAfter4xx != 0 {
			t.Fatalf("expected 0 errorRate for client 4xx errors, got %v", errRateAfter4xx)
		}

		// Server / transient / retryable errors must count toward errorRate.
		p.Report(naming.Feedback{Endpoint: ep, Latency: time.Millisecond, Err: errors.New(errors.CodeInternal, "boom")})
		p.mu.Lock()
		errRateAfter5xx := p.stats["ep-1"].errorRate
		p.mu.Unlock()
		if errRateAfter5xx <= 0 {
			t.Fatalf("expected positive errorRate after CodeInternal, got %v", errRateAfter5xx)
		}
	})
}

func TestStaticRegistryWatchNilAndAfterFuncCancel(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(map[string][]naming.Endpoint{
		"svc": {{ID: "1", Address: "127.0.0.1:8080"}},
	})

	// nil context must not panic and must deliver initial snapshot.
	var nilCtx context.Context
	chNil, err := reg.Watch(nilCtx, "svc")
	if err != nil {
		t.Fatalf("Watch(nil): %v", err)
	}
	ev := <-chNil
	if len(ev.Endpoints) != 1 || ev.Endpoints[0].Address != "127.0.0.1:8080" {
		t.Fatalf("unexpected Watch(nil) event: %+v", ev)
	}

	// Cancelable context closes channel promptly via context.AfterFunc.
	ctx, cancel := context.WithCancel(t.Context())
	ch, err := reg.Watch(ctx, "svc")
	if err != nil {
		t.Fatalf("Watch(ctx): %v", err)
	}
	<-ch
	cancel()
	for range ch {
	}
}

