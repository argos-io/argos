package hedging_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/governance/hedging"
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

func TestHedgingChildPanicRecoveryAndTimerReuseSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		itc := hedging.ClientInterceptor(hedging.Policy{
			MaxAttempts:        3,
			Delay:              40 * time.Millisecond,
			AllowNonIdempotent: true,
		})

		// 1. Panic in hedged child attempt converts to canonical CodeInternal and cancels peers cleanly.
		var attempts atomic.Int32
		primaryCanceled := make(chan struct{}, 1)
		hPanic := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			if attempts.Add(1) == 1 {
				<-ctx.Done()
				primaryCanceled <- struct{}{}
				return nil, errors.From(ctx.Err())
			}
			panic("hedged attempt exploded")
		})
		_, err := hPanic(t.Context(), &message.Envelope{})
		ae := errors.From(err)
		if ae == nil || ae.Code != errors.CodeInternal || ae.Message != "hedged attempt panicked" {
			t.Fatalf("expected sanitized CodeInternal from child panic, got %+v", err)
		}
		<-primaryCanceled

		// 2. Early retryable failure immediately triggers attempt 2 and resets stagger timer for attempt 3.
		var seq atomic.Int32
		hStagger := itc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			switch seq.Add(1) {
			case 1:
				time.Sleep(10 * time.Millisecond)
				return nil, errors.New(errors.CodeUnavailable, "try1").WithRetryable(true)
			case 2:
				// Hangs so stagger timer fires attempt 3 at 10ms + 40ms = 50ms.
				<-ctx.Done()
				return nil, errors.From(ctx.Err())
			default:
				return &message.Envelope{Body: "third-wins"}, nil
			}
		})
		start := time.Now()
		resp, err := hStagger(t.Context(), &message.Envelope{})
		if err != nil || resp == nil || resp.Body != "third-wins" {
			t.Fatalf("expected third attempt victory, got resp=%+v err=%v", resp, err)
		}
		if elapsed := time.Since(start); elapsed != 50*time.Millisecond {
			t.Fatalf("expected 10ms + 40ms stagger = 50ms, got %v", elapsed)
		}
	})
}

func TestHedgingDescriptorAppReloadFilterFactoryAndSchemaSynctest(t *testing.T) {
	t.Parallel()

	desc := hedging.Descriptor()
	if desc.Ref.Kind != plugin.KindFilter || desc.Ref.Name != "hedging" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"max_attempts", "delay"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	for _, bad := range []map[string]any{
		{"max_attempts": -2},
		{"max_attempts": "two"},
		{"delay": 50},
		{"delay": "-10ms"},
		{"delay": "later"},
		{"allow_non_idempotent": "nope"},
	} {
		if _, err := desc.New(t.Context(), config.NewMapDecoder(bad), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %v, got %v", bad, err)
		}
	}

	synctest.Test(t, func(t *testing.T) {
		cat := plugin.NewCatalog()
		if err := cat.Register(desc); err != nil {
			t.Fatal(err)
		}

		cfg := config.NewStore()
		cfg.RegisterSchema(
			config.FieldMeta{Path: "interceptor.hedging.max_attempts", Type: "integer", Mutability: config.MutabilityDynamic},
			config.FieldMeta{Path: "interceptor.hedging.delay", Type: "duration", Mutability: config.MutabilityDynamic},
		)
		cfg.SetDefault("interceptor.hedging.max_attempts", 2)
		cfg.SetDefault("interceptor.hedging.delay", "30ms")

		cli := client.New()
		a := app.FromConfig(cfg,
			app.WithCatalog(cat),
			app.WithEnabledPlugins(desc.Ref),
			app.WithClient("svc", cli),
		)
		if err := a.Start(t.Context()); err != nil {
			t.Fatalf("App.Start: %v", err)
		}
		defer func() { _ = a.Shutdown(t.Context()) }()

		specs := cli.LogicalFilterChain().Specs()
		if len(specs) != 1 || specs[0].Priority != pipeline.PriorityRetry {
			t.Fatalf("expected StageClientLogical hedging filter at PriorityRetry, got %+v", specs)
		}

		var seq atomic.Int32
		h := cli.LogicalFilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageClientLogical}, func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			if seq.Add(1) == 1 {
				<-ctx.Done()
				return nil, errors.From(ctx.Err())
			}
			return &message.Envelope{Body: "hedged"}, nil
		})

		idemCtx := client.ContextWithIdempotent(t.Context(), true)
		start := time.Now()
		resp, err := h(idemCtx, &message.Envelope{})
		if err != nil || resp.Body != "hedged" || time.Since(start) != 30*time.Millisecond {
			t.Fatalf("expected 30ms hedge win, elapsed=%v err=%v", time.Since(start), err)
		}

		// Reload delay to 80ms and verify live update.
		if err := a.Reload(t.Context(), func(draft *config.Store) error {
			draft.SetOverride("interceptor.hedging.delay", "80ms")
			return nil
		}); err != nil {
			t.Fatalf("App.Reload: %v", err)
		}
		seq.Store(0)
		start = time.Now()
		resp, err = h(idemCtx, &message.Envelope{})
		if err != nil || resp.Body != "hedged" || time.Since(start) != 80*time.Millisecond {
			t.Fatalf("expected reloaded 80ms hedge win, elapsed=%v err=%v", time.Since(start), err)
		}

		// FilterFactory per-rule instantiation & Reload.
		inst, _ := a.Resolve(desc.Ref)
		ff := inst.(plugin.FilterFactory)
		rf, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
			"max_attempts": 2,
			"delay":        "25ms",
		}))
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		if err := rf.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{
			"max_attempts": 2,
			"delay":        "15ms",
		})); err != nil {
			t.Fatalf("rf.Reload: %v", err)
		}
		var rSeq atomic.Int32
		t0 := time.Now()
		_, err = rf.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			if rSeq.Add(1) == 1 {
				<-ctx.Done()
				return nil, errors.From(ctx.Err())
			}
			return &message.Envelope{}, nil
		})(idemCtx, &message.Envelope{})
		if err != nil || time.Since(t0) != 15*time.Millisecond {
			t.Fatalf("expected per-rule reloaded 15ms delay, elapsed=%v err=%v", time.Since(t0), err)
		}
		_ = rf.(plugin.Stopper).Stop(t.Context())
	})
}

