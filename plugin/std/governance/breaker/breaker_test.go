package breaker_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/plugin/std/governance/breaker"
)

func TestBreakerTransitionsAndEndpointIsolationSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := breaker.New(breaker.Policy{
			Window:            10 * time.Second,
			MinRequests:       4,
			FailureRatio:      0.5,
			OpenTimeout:       5 * time.Second,
			HalfOpenMaxProbes: 1,
			Scope:             breaker.ScopeEndpoint,
		})

		ciA := pipeline.CallInfo{
			Service:  "svc.v1.Svc",
			Method:   "Do",
			Endpoint: &naming.Endpoint{Address: "10.0.0.1:8080"},
		}
		ciB := pipeline.CallInfo{
			Service:  "svc.v1.Svc",
			Method:   "Do",
			Endpoint: &naming.Endpoint{Address: "10.0.0.2:8080"},
		}

		var failNext bool
		h := br.Interceptor().WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
			if failNext {
				return nil, errors.New(errors.CodeInternal, "boom").WithRetryable(true)
			}
			return &message.Envelope{Body: "ok"}, nil
		})

		ctxA := pipeline.WithCallInfo(t.Context(), ciA)
		ctxB := pipeline.WithCallInfo(t.Context(), ciB)
		req := &message.Envelope{Service: "svc.v1.Svc", Method: "Do"}

		// 2 ok + 2 failures -> 4 requests >= MinRequests and 50% ratio -> opens A only.
		failNext = false
		_, _ = h(ctxA, req)
		_, _ = h(ctxA, req)
		failNext = true
		_, _ = h(ctxA, req)
		_, _ = h(ctxA, req)

		if got := br.StateOf("10.0.0.1:8080"); got != breaker.StateOpen {
			t.Fatalf("expected endpoint A open, got %s", got)
		}
		if got := br.StateOf("10.0.0.2:8080"); got != breaker.StateClosed {
			t.Fatalf("expected endpoint B isolated & closed, got %s", got)
		}

		// Endpoint A immediately fails open with RetryAfter
		_, err := h(ctxA, req)
		ae := errors.From(err)
		if ae == nil || ae.Code != errors.CodeUnavailable || !ae.Retryable || ae.RetryAfter <= 0 {
			t.Fatalf("expected retryable Unavailable while open, got %+v", ae)
		}

		// Endpoint B still succeeds
		failNext = false
		if _, err := h(ctxB, req); err != nil {
			t.Fatalf("endpoint B should succeed while A is open, got %v", err)
		}

		// Advance virtual time past OpenTimeout -> HalfOpen
		time.Sleep(5 * time.Second)
		if got := br.StateOf("10.0.0.1:8080"); got != breaker.StateHalfOpen {
			t.Fatalf("expected endpoint A half_open after cooldown, got %s", got)
		}

		// Failing probe re-opens immediately
		failNext = true
		if _, err := h(ctxA, req); errors.CodeOf(err) != errors.CodeInternal {
			t.Fatalf("expected probe failure error, got %v", err)
		}
		if got := br.StateOf("10.0.0.1:8080"); got != breaker.StateOpen {
			t.Fatalf("expected endpoint A re-opened on failed probe, got %s", got)
		}

		// Cooldown again -> successful probe closes circuit
		time.Sleep(5 * time.Second)
		failNext = false
		if _, err := h(ctxA, req); err != nil {
			t.Fatalf("expected half-open probe success, got %v", err)
		}
		if got := br.StateOf("10.0.0.1:8080"); got != breaker.StateClosed {
			t.Fatalf("expected endpoint A closed after successful probe, got %s", got)
		}

		// Verify Inspect snapshot shape
		snap := br.Inspect().(map[string]any)
		circuits := snap["circuits"].(map[string]breaker.CircuitSnapshot)
		if circuits["10.0.0.1:8080"].State != "closed" {
			t.Fatalf("unexpected inspect snapshot: %+v", snap)
		}
	})
}

func TestBreakerPluginDescriptor(t *testing.T) {
	t.Parallel()

	d := breaker.Descriptor()
	inst, err := d.New(t.Context(), config.NewMapDecoder(map[string]any{
		"min_requests": 2,
		"open_timeout": "2s",
	}), nil)
	if err != nil {
		t.Fatalf("Descriptor.New failed: %v", err)
	}
	ff := inst.(interface {
		NewFilter(context.Context, config.Decoder) (pipeline.Interceptor, error)
		Inspect() any
	})
	if _, err := ff.NewFilter(t.Context(), nil); err != nil {
		t.Fatalf("NewFilter failed: %v", err)
	}
	_ = ff.Inspect()
}
