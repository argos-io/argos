package hedging_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/plugin/std/governance/hedging"
)

func TestHedgingIdempotencyGuardAndFastHedgeWinnerSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		itc := hedging.ClientInterceptor(hedging.Policy{
			MaxAttempts: 2,
			Delay:       50 * time.Millisecond,
		})

		// 1. Non-idempotent calls MUST NOT hedge
		var nonIdemHits atomic.Int32
		hNonIdem := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			nonIdemHits.Add(1)
			time.Sleep(100 * time.Millisecond)
			return &message.Envelope{Body: "single"}, nil
		})
		nonIdemCtx := client.ContextWithIdempotent(t.Context(), false)
		resp, err := hNonIdem(nonIdemCtx, &message.Envelope{})
		if err != nil || resp.Body != "single" || nonIdemHits.Load() != 1 {
			t.Fatalf("non-idempotent call should run once without hedging: hits=%d err=%v", nonIdemHits.Load(), err)
		}

		// 2. Idempotent slow primary triggers hedge at 50ms, fast hedge wins at +10ms and cancels primary
		var attempt atomic.Int32
		primaryCanceled := make(chan bool, 1)
		hSlowPrimary := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			n := attempt.Add(1)
			if n == 1 {
				// Primary hangs until canceled or 500ms
				select {
				case <-ctx.Done():
					primaryCanceled <- true
					return nil, errors.From(ctx.Err())
				case <-time.After(500 * time.Millisecond):
					primaryCanceled <- false
					return &message.Envelope{Body: "primary"}, nil
				}
			}
			// Hedged attempt completes quickly in 10ms
			time.Sleep(10 * time.Millisecond)
			return &message.Envelope{Body: "hedged-winner"}, nil
		})

		start := time.Now()
		idemCtx := client.ContextWithIdempotent(t.Context(), true)
		winResp, err := hSlowPrimary(idemCtx, &message.Envelope{})
		elapsed := time.Since(start)
		if err != nil || winResp.Body != "hedged-winner" {
			t.Fatalf("expected hedged-winner, got resp=%+v err=%v", winResp, err)
		}
		if elapsed != 60*time.Millisecond {
			t.Fatalf("expected deterministic virtual completion at 60ms (50ms delay + 10ms), got %v", elapsed)
		}
		if !<-primaryCanceled {
			t.Fatal("expected slow primary attempt to be canceled immediately upon hedge victory")
		}
	})
}
