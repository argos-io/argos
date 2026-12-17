package ratelimit_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/governance/ratelimit"
)

func TestRateLimitPerKeyLRUAndIdleTTLProtectInFlight(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lim := ratelimit.New(ratelimit.Policy{
			Rate:          1,
			Burst:         1,
			MaxConcurrent: 1,
			MaxKeys:       2,
			IdleTTL:       5 * time.Second,
		})

		// Acquire busy-key and keep it in-flight.
		relBusy, _, ok := lim.AllowKey("busy")
		if !ok {
			t.Fatal("expected busy key allowed")
		}

		// Create 4 more keys; MaxKeys=2 should evict idle ones but NEVER evict "busy".
		for i := 0; i < 4; i++ {
			rel, _, ok := lim.AllowKey(fmt.Sprintf("k-%d", i))
			if !ok {
				t.Fatalf("k-%d expected allowed", i)
			}
			rel()
		}

		// "busy" still enforces MaxConcurrent=1 because it was never evicted.
		if _, _, ok := lim.AllowKey("busy"); ok {
			t.Fatal("in-flight busy key was evicted and bypassed MaxConcurrent")
		}
		snap := lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 2 {
			t.Fatalf("tracked_keys = %d, want 2", tracked)
		}

		// Advance past IdleTTL while "busy" is still in-flight: idle keys evicted, busy stays.
		time.Sleep(6 * time.Second)
		snap = lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 1 {
			t.Fatalf("expected only in-flight key after IdleTTL, got %d", tracked)
		}

		// Release "busy" and advance past IdleTTL again -> all keys evicted.
		relBusy()
		time.Sleep(6 * time.Second)
		snap = lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 0 {
			t.Fatalf("expected all idle keys evicted, got %d", tracked)
		}
	})
}

type fakeRateStream struct {
	ctx  context.Context
	meta message.Metadata
}

func (f *fakeRateStream) Context() context.Context         { return f.ctx }
func (f *fakeRateStream) Meta() message.Metadata           { return f.meta }
func (f *fakeRateStream) Session() message.SessionView     { return nil }
func (f *fakeRateStream) Send(*message.Envelope) error     { return nil }
func (f *fakeRateStream) Recv() (*message.Envelope, error) { return nil, nil }
func (f *fakeRateStream) CloseSend() error                 { return nil }

func TestRateLimitReleaseMoveToFrontStreamKeyFuncAndSanitizeSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// 1. Long-running stream release() moves bucket to LRU front so older idle keys
		// do not stay pinned behind it at LRU back.
		lim := ratelimit.New(ratelimit.Policy{
			MaxConcurrent: 1,
			MaxKeys:       3,
			IdleTTL:       5 * time.Second,
		})
		relLong, _, ok := lim.AllowKey("long-stream")
		if !ok {
			t.Fatal("expected long-stream allowed")
		}
		time.Sleep(1 * time.Second)
		relOld, _, ok := lim.AllowKey("old-idle")
		if !ok {
			t.Fatal("expected old-idle allowed")
		}
		relOld()

		// At t=7s: old-idle has been idle 6s (> 5s IdleTTL); long-stream releases now.
		// Because release() calls MoveToFront, old-idle is at LRU Back and gets evicted!
		time.Sleep(6 * time.Second)
		relLong()
		snap := lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 1 {
			t.Fatalf("expected old-idle evicted while newly released long-stream stays fresh, got tracked=%d", tracked)
		}

		// 2. Stream Interceptor populates Envelope with CallInfo + Stream.Meta + StreamHead headers for KeyFunc.
		var observedMethod, observedTenant, observedHeadHdr string
		streamLim := ratelimit.New(ratelimit.Policy{
			Rate:  1,
			Burst: 1,
			KeyFunc: func(_ context.Context, req *message.Envelope) string {
				if req == nil {
					return ""
				}
				observedMethod = req.FullMethod()
				observedTenant = req.Meta.Get("x-tenant")
				observedHeadHdr = req.Meta.Get("x-head-only")
				return observedTenant
			},
		})
		sh := streamLim.Interceptor().WrapStream(func(context.Context, pipeline.Stream) error {
			return nil
		})
		ctx := transport.WithStreamHead(
			pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{
				Service: "chat.v1.Chat",
				Method:  "Subscribe",
				Pattern: message.PatternServerStream,
			}),
			transport.StreamHead{Headers: message.Metadata{"x-head-only": {"from-head"}, "x-tenant": {"overridden"}}},
		)
		stA := &fakeRateStream{ctx: ctx, meta: message.Metadata{"x-tenant": {"acme"}}}
		if err := sh(ctx, stA); err != nil {
			t.Fatalf("first tenant-acme stream failed: %v", err)
		}
		if observedMethod != "/chat.v1.Chat/Subscribe" || observedTenant != "acme" || observedHeadHdr != "from-head" {
			t.Fatalf("unexpected Stream KeyFunc envelope: method=%q tenant=%q head=%q", observedMethod, observedTenant, observedHeadHdr)
		}
		if err := sh(ctx, stA); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected second tenant-acme stream rate-limited, got %v", err)
		}
		stB := &fakeRateStream{ctx: ctx, meta: message.Metadata{"x-tenant": {"beta"}}}
		if err := sh(ctx, stB); err != nil {
			t.Fatalf("isolated tenant-beta stream should pass, got %v", err)
		}

		// 3. Non-finite (NaN, ±Inf) and negative Rate/Burst sanitize safely without NaN tokens.
		for _, bad := range []ratelimit.Policy{
			{Rate: math.NaN(), Burst: -3},
			{Rate: math.Inf(1), Burst: -1},
			{Rate: math.Inf(-1), Burst: 0},
			{Rate: -10, Burst: -5, MaxConcurrent: -2},
		} {
			sLim := ratelimit.New(bad)
			rel, _, ok := sLim.Allow()
			if !ok {
				t.Fatalf("sanitized disabled policy %+v should allow", bad)
			}
			rel()
			insp := sLim.Inspect().(map[string]any)
			if insp["rate"].(float64) != 0 || insp["burst"].(int) < 0 || math.IsNaN(insp["tokens"].(float64)) {
				t.Fatalf("unsanitized limiter state for %+v: %+v", bad, insp)
			}
		}
	})
}
