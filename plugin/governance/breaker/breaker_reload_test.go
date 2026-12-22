package breaker_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/governance/breaker"
)

var errBoom = errors.New(errors.CodeInternal, "boom").WithRetryable(true)

func tripAndCool(t *testing.T, br *breaker.Breaker, key string) {
	t.Helper()
	for range 2 {
		rec, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("Acquire while closed: %v", err)
		}
		rec(errBoom)
	}
	if got := br.StateOf(key); got != breaker.StateOpen {
		t.Fatalf("expected open after failures, got %s", got)
	}
	time.Sleep(5 * time.Second)
}

func newTestBreaker() *breaker.Breaker {
	return breaker.New(breaker.Policy{
		Window:            10 * time.Second,
		MinRequests:       2,
		FailureRatio:      0.5,
		OpenTimeout:       5 * time.Second,
		HalfOpenMaxProbes: 1,
	})
}

func TestBreakerStaleOutcomeNotCountedAsProbeSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := newTestBreaker()
		const key = "svc/Slow"

		// Slow call admitted while closed; it completes only after the circuit
		// has opened and moved to half-open.
		recSlow, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		tripAndCool(t, br, key)

		probe, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("expected half-open probe admitted, got %v", err)
		}
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("expected half_open, got %s", got)
		}

		// Stale success from the closed generation must NOT close the circuit.
		recSlow(nil)
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("stale closed-generation outcome changed half-open state to %s", got)
		}
		// The real probe still owns the only slot.
		if _, err := br.Acquire(key); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected probe slot saturated, got %v", err)
		}
		probe(nil)
		if got := br.StateOf(key); got != breaker.StateClosed {
			t.Fatalf("expected closed after real probe success, got %s", got)
		}
		// Double-invocation of a record func is idempotent.
		probe(errBoom)
		if got := br.StateOf(key); got != breaker.StateClosed {
			t.Fatalf("repeated record must be ignored, got %s", got)
		}
	})
}

func TestBreakerPanicReleasesProbeSlotSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := newTestBreaker()
		ci := pipeline.CallInfo{Service: "svc", Method: "Panic", Operation: &contract.Operation{Service: "svc", Name: "Panic"}}
		ctx := pipeline.WithCallInfo(t.Context(), ci)
		key := ci.FullMethod()

		tripAndCool(t, br, key)

		h := br.Interceptor().WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			panic("handler exploded")
		})
		func() {
			defer func() {
				if r := recover(); r != "handler exploded" {
					t.Fatalf("expected original panic to propagate, got %v", r)
				}
			}()
			_, _ = h(ctx, &message.Envelope{})
		}()

		if got := br.StateOf(key); got != breaker.StateOpen {
			t.Fatalf("panicking probe must count as failure and re-open, got %s", got)
		}
		time.Sleep(5 * time.Second)
		ok := br.Interceptor().WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return &message.Envelope{}, nil
		})
		if _, err := ok(ctx, &message.Envelope{}); err != nil {
			t.Fatalf("probe slot leaked after panic: %v", err)
		}
		if got := br.StateOf(key); got != breaker.StateClosed {
			t.Fatalf("expected closed after successful probe, got %s", got)
		}
	})
}

func TestBreakerCallerCancellationIsNeutralSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := newTestBreaker()
		ci := pipeline.CallInfo{Service: "svc", Method: "Cancel", Operation: &contract.Operation{Service: "svc", Name: "Cancel"}}
		key := ci.FullMethod()

		h := br.Interceptor().WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			<-ctx.Done()
			return nil, errors.From(ctx.Err())
		})
		cancelled := func() context.Context {
			ctx, cancel := context.WithCancel(pipeline.WithCallInfo(t.Context(), ci))
			cancel()
			return ctx
		}

		// Closed: caller cancellations are not counted at all.
		for range 5 {
			_, _ = h(cancelled(), &message.Envelope{})
		}
		snap := br.Inspect().(map[string]any)["circuits"].(map[string]breaker.CircuitSnapshot)
		if s := snap[key]; s.Requests != 0 || s.Failures != 0 {
			t.Fatalf("caller cancellations must be neutral while closed, got %+v", s)
		}

		// Half-open: a cancelled probe releases its slot without closing or re-opening.
		tripAndCool(t, br, key)
		if _, err := h(cancelled(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeCanceled {
			t.Fatalf("expected canceled error passthrough, got %v", err)
		}
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("cancelled probe must be neutral, got %s", got)
		}
		rec, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("cancelled probe leaked its slot: %v", err)
		}
		// Canceling via Acquire record callback (both raw context.Canceled and canonical CodeCanceled)
		// must also release the half-open probe slot cleanly without closing or re-opening!
		rec(context.Canceled)
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("Acquire record(context.Canceled) must keep half_open, got %s", got)
		}
		rec2, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("probe slot not released after Acquire context.Canceled: %v", err)
		}
		rec2(errors.New(errors.CodeCanceled, "upstream canceled"))
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("Acquire record(CodeCanceled) must keep half_open, got %s", got)
		}

		// Record(key, canceled) is likewise neutral in both HalfOpen and Closed.
		if err := br.Allow(key); err != nil {
			t.Fatalf("Allow after neutral probe release failed: %v", err)
		}
		br.Record(key, errors.New(errors.CodeCanceled, "caller canceled"))
		if got := br.StateOf(key); got != breaker.StateHalfOpen {
			t.Fatalf("Record(CodeCanceled) must keep half_open, got %s", got)
		}

		recFinal, err := br.Acquire(key)
		if err != nil {
			t.Fatalf("final probe Acquire failed: %v", err)
		}
		recFinal(nil)
		if got := br.StateOf(key); got != breaker.StateClosed {
			t.Fatalf("expected closed, got %s", got)
		}

		br.Record(key, context.Canceled)
		br.Record(key, errors.New(errors.CodeCanceled, "canceled"))
		snapAfter := br.Inspect().(map[string]any)["circuits"].(map[string]breaker.CircuitSnapshot)
		if s := snapAfter[key]; s.Requests != 0 || s.Failures != 0 {
			t.Fatalf("Record cancellations while closed must not count samples, got %+v", s)
		}
	})
}

type managedFilter interface {
	pipeline.Interceptor
	plugin.Reloader
	plugin.Inspector
	plugin.Stopper
}

func TestBreakerFilterReloadsInPlaceSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		inst, err := breaker.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{
			"min_requests": 100,
			"open_timeout": "2s",
		}), nil)
		if err != nil {
			t.Fatalf("Descriptor.New: %v", err)
		}
		ff := inst.(plugin.FilterFactory)
		ic, err := ff.NewFilter(t.Context(), config.NewMapDecoder(nil))
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		mf, ok := ic.(managedFilter)
		if !ok {
			t.Fatalf("filter %T must implement Interceptor+Reloader+Inspector+Stopper", ic)
		}

		h := mf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, errBoom
		})
		ci := pipeline.CallInfo{Service: "svc", Method: "Reload", Operation: &contract.Operation{Service: "svc", Name: "Reload"}}
		ctx := pipeline.WithCallInfo(t.Context(), ci)
		_, _ = h(ctx, &message.Envelope{})
		if st := mf.Inspect().(map[string]any)["circuits"].(map[string]breaker.CircuitSnapshot)[ci.FullMethod()].State; st != "closed" {
			t.Fatalf("min_requests=100 must keep circuit closed, got %s", st)
		}

		// Reload in place with string / json.Number numerics.
		for range 3 {
			if err := mf.Reload(t.Context(), config.NewMapDecoder(map[string]any{
				"min_requests":  "2",
				"failure_ratio": json.Number("0.5"),
			})); err != nil {
				t.Fatalf("Reload: %v", err)
			}
		}
		if _, isSingle := inst.(plugin.Inspector).Inspect().(map[string]any); !isSingle {
			t.Fatalf("reload must not grow plugin instances: %+v", inst.(plugin.Inspector).Inspect())
		}
		_, _ = h(ctx, &message.Envelope{})
		if st := mf.Inspect().(map[string]any)["circuits"].(map[string]breaker.CircuitSnapshot)[ci.FullMethod()].State; st != "open" {
			t.Fatalf("reloaded policy must apply to the existing breaker, got %s", st)
		}
		if got := mf.Inspect().(map[string]any)["open_timeout"]; got != "2s" {
			t.Fatalf("plugin-level defaults must be preserved on reload, got %v", got)
		}

		// Invalid reload is rejected and leaves the policy untouched.
		for _, bad := range []map[string]any{
			{"failure_ratio": "half"},
			{"failure_ratio": 1.5},
			{"min_requests": 2.5},
			{"window": "soon"},
			{"scope": "galaxy"},
		} {
			if err := mf.Reload(t.Context(), config.NewMapDecoder(bad)); errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected InvalidArgument for %v, got %v", bad, err)
			}
		}

		if err := mf.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if got, _ := inst.(plugin.Inspector).Inspect().([]any); len(got) != 0 {
			t.Fatalf("stopped filter must be removed from plugin instances, got %+v", got)
		}
	})
}

func TestBreakerConfigNumericForms(t *testing.T) {
	t.Parallel()

	for _, v := range []any{1, int64(1), 1.0, json.Number("1"), "1", " 0.75 "} {
		if _, err := breaker.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{"failure_ratio": v}), nil); err != nil {
			t.Fatalf("failure_ratio %T(%v) rejected: %v", v, v, err)
		}
	}
	for _, v := range []any{"1", int64(3), 3.0, json.Number("3")} {
		if _, err := breaker.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{"min_requests": v}), nil); err != nil {
			t.Fatalf("min_requests %T(%v) rejected: %v", v, v, err)
		}
	}
	if _, err := breaker.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{"failure_ratio": true}), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for bool failure_ratio, got %v", err)
	}
	inst, _ := breaker.Descriptor().New(t.Context(), nil, nil)
	if _, err := inst.(plugin.FilterFactory).NewFilter(t.Context(), config.NewMapDecoder(map[string]any{"min_requests": "many"})); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected NewFilter InvalidArgument, got %v", err)
	}
}

func TestBreakerNonTripCodesUnmatchedHardCapAndFilterProvider(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := breaker.New(breaker.Policy{
			Window:       10 * time.Second,
			MinRequests:  2,
			FailureRatio: 0.5,
			OpenTimeout:  30 * time.Second,
			MaxKeys:      2,
		})

		// 1. CodeUnimplemented, CodeOutOfRange, CodeAborted must NOT trip the breaker.
		for _, code := range []errors.Code{errors.CodeUnimplemented, errors.CodeOutOfRange, errors.CodeAborted} {
			key := "svc/" + code.String()
			for range 4 {
				br.Record(key, errors.New(code, "client/contract error"))
			}
			if got := br.StateOf(key); got != breaker.StateClosed {
				t.Fatalf("code %s must not trip breaker, got %s", code, got)
			}
		}

		// 2. CallInfo with Operation == nil normalizes key to "_unmatched".
		unmatchedCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{Service: "random", Method: "scan"})
		h := br.Interceptor().WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, errBoom
		})
		_, _ = h(unmatchedCtx, &message.Envelope{})
		_, _ = h(unmatchedCtx, &message.Envelope{})
		if got := br.StateOf("_unmatched"); got != breaker.StateOpen {
			t.Fatalf("expected ci.Operation==nil normalized to _unmatched and opened, got %s", got)
		}

		// 3. Hard cap bounds active/open entries to 2 * MaxKeys = 4.
		for i := range 6 {
			key := "open/" + string(rune('a'+i))
			br.Record(key, errBoom)
			br.Record(key, errBoom)
		}
		if tracked := br.Inspect().(map[string]any)["tracked_keys"].(int); tracked != 4 {
			t.Fatalf("expected tracked_keys hard-capped at 2*MaxKeys=4, got %d", tracked)
		}
	})

	// 4. ConfigSchema marks fields dynamic and plugin implements FilterProvider+Reloader.
	desc := breaker.Descriptor()
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema: %v", err)
	}
	for k, raw := range schema["properties"].(map[string]any) {
		if raw.(map[string]any)["x-mutability"] != "dynamic" {
			t.Fatalf("expected %q marked x-mutability=dynamic", k)
		}
	}
	inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{"min_requests": 10}), nil)
	if err != nil {
		t.Fatal(err)
	}
	specs := inst.(plugin.FilterProvider).Filters()
	if len(specs) != 1 || specs[0].Priority != pipeline.PriorityBreaker {
		t.Fatalf("unexpected FilterProvider specs: %+v", specs)
	}
	if err := inst.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{"min_requests": 1})); err != nil {
		t.Fatal(err)
	}
}
