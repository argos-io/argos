package ratelimit_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/plugin/std/governance/ratelimit"
)

func TestRateLimitBucketConcurrencyAndReloadSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lim := ratelimit.New(ratelimit.Policy{
			Rate:          10, // 1 token per 100ms
			Burst:         2,
			MaxConcurrent: 2,
		})

		h := lim.Interceptor().WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
			return &message.Envelope{Body: "ok"}, nil
		})
		req := &message.Envelope{Service: "s", Method: "m"}

		// Consume initial burst of 2 immediately
		for i := 0; i < 2; i++ {
			if _, err := h(t.Context(), req); err != nil {
				t.Fatalf("burst call %d unexpected error: %v", i, err)
			}
		}

		// 3rd call hits token exhaustion immediately
		_, err := h(t.Context(), req)
		ae := errors.From(err)
		if ae == nil || ae.Code != errors.CodeResourceExhausted || !ae.Retryable || ae.RetryAfter <= 0 {
			t.Fatalf("expected ResourceExhausted with RetryAfter, got %+v", ae)
		}

		// Virtual sleep 100ms refills 1 token cleanly
		time.Sleep(100 * time.Millisecond)
		if _, err := h(t.Context(), req); err != nil {
			t.Fatalf("expected call after 100ms virtual refill to pass, got %v", err)
		}

		// Verify MaxConcurrent cap independently with token bucket disabled
		lim.UpdatePolicy(ratelimit.Policy{Rate: 0, MaxConcurrent: 2})
		r1, _, ok1 := lim.Allow()
		r2, _, ok2 := lim.Allow()
		if !ok1 || !ok2 {
			t.Fatal("expected first 2 concurrent slots allowed")
		}
		if _, _, ok3 := lim.Allow(); ok3 {
			t.Fatal("expected 3rd concurrent slot rejected")
		}
		r1()
		r2()

		// Hot reload raises Burst and Rate via config.Decoder
		if err := lim.Reload(t.Context(), config.NewMapDecoder(map[string]any{
			"rate":           100.0,
			"burst":          5,
			"max_concurrent": 5,
		})); err != nil {
			t.Fatalf("Reload failed: %v", err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := h(t.Context(), req); err != nil {
					t.Errorf("concurrent call after reload failed: %v", err)
				}
			}()
		}
		wg.Wait()

		snap := lim.Inspect().(map[string]any)
		if snap["burst"] != 5 || snap["in_flight"] != 0 {
			t.Fatalf("unexpected ratelimit Inspect snapshot: %+v", snap)
		}
	})
}
