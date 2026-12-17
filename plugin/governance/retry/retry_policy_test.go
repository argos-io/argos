package retry_test

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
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
	"github.com/argos-io/argos/plugin/governance/retry"
)

// runRetry invokes the retry interceptor around a handler that fails failFirst times
// with retryable Unavailable (carrying retryAfter), returning elapsed virtual time,
// attempts and the final error.
func runRetry(t *testing.T, ctx context.Context, p retry.Policy, failFirst int, retryAfter time.Duration, req *message.Envelope) (time.Duration, int, error) {
	t.Helper()
	p.AllowNonIdempotent = true
	attempts := 0
	h := retry.ClientInterceptor(p).WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		attempts++
		if attempts <= failFirst {
			return nil, errors.New(errors.CodeUnavailable, "flaky").WithRetryable(true).WithRetryAfter(retryAfter)
		}
		return &message.Envelope{}, nil
	})
	if req == nil {
		req = &message.Envelope{}
	}
	start := time.Now()
	_, err := h(ctx, req)
	return time.Since(start), attempts, err
}

func TestRetryBackoffExponentOverflowClampedSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		elapsed, attempts, err := runRetry(t, t.Context(), retry.Policy{
			MaxAttempts:    3,
			InitialBackoff: time.Second,
			MaxBackoff:     3 * time.Second,
			Multiplier:     1e300, // second backoff overflows time.Duration without clamping
		}, 2, 0, nil)
		if err != nil || attempts != 3 {
			t.Fatalf("expected success on 3rd attempt, got attempts=%d err=%v", attempts, err)
		}
		if elapsed != 4*time.Second {
			t.Fatalf("expected 1s + MaxBackoff(3s) = 4s, got %v", elapsed)
		}
	})
}

func TestRetryJitterNeverUndercutsRetryAfterSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		for range 50 {
			elapsed, _, err := runRetry(t, t.Context(), retry.Policy{
				MaxAttempts:    2,
				InitialBackoff: 10 * time.Millisecond,
				JitterFraction: 0.9,
			}, 1, time.Second, nil)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if elapsed < time.Second {
				t.Fatalf("jittered wait %v undercut RetryAfter 1s", elapsed)
			}
		}
	})
}

func TestRetryAfterCappedSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		elapsed, _, err := runRetry(t, t.Context(), retry.Policy{
			MaxAttempts:   2,
			MaxRetryAfter: 2 * time.Second,
		}, 1, time.Hour, nil)
		if err != nil || elapsed != 2*time.Second {
			t.Fatalf("expected RetryAfter capped to 2s, got elapsed=%v err=%v", elapsed, err)
		}

		elapsed, _, err = runRetry(t, t.Context(), retry.Policy{MaxAttempts: 2}, 1, time.Hour, nil)
		if err != nil || elapsed != retry.DefaultMaxRetryAfter {
			t.Fatalf("expected default cap %v, got elapsed=%v err=%v", retry.DefaultMaxRetryAfter, elapsed, err)
		}
	})
}

func TestRetryStopsWhenWaitExceedsDeadlineSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		elapsed, attempts, err := runRetry(t, ctx, retry.Policy{MaxAttempts: 5}, 5, time.Second, nil)
		if attempts != 1 || elapsed != 0 {
			t.Fatalf("expected immediate give-up after 1 attempt, got attempts=%d elapsed=%v", attempts, elapsed)
		}
		if errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected last attempt error returned, got %v", err)
		}
	})
}

func TestRetryIsolatesMetaPerAttemptSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		req := &message.Envelope{Meta: message.Metadata{"x-tenant": {"acme"}}}
		attempts := 0
		h := retry.ClientInterceptor(retry.Policy{MaxAttempts: 3, AllowNonIdempotent: true}).WrapUnary(
			func(_ context.Context, r *message.Envelope) (*message.Envelope, error) {
				attempts++
				if got := r.Meta.Get("x-attempt"); got != "" {
					t.Errorf("attempt %d observed leaked metadata x-attempt=%q", attempts, got)
				}
				if got := r.Meta.Get("x-tenant"); got != "acme" {
					t.Errorf("attempt %d lost caller metadata, x-tenant=%q", attempts, got)
				}
				r.Meta.Set("x-attempt", strconv.Itoa(attempts))
				if attempts < 3 {
					return nil, errors.New(errors.CodeUnavailable, "flaky").WithRetryable(true)
				}
				return &message.Envelope{}, nil
			})
		if _, err := h(t.Context(), req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts != 3 {
			t.Fatalf("expected 3 attempts, got %d", attempts)
		}
		if got := req.Meta.Get("x-attempt"); got != "" {
			t.Fatalf("caller request Meta mutated by attempts: x-attempt=%q", got)
		}
	})
}

func TestRetryIsolatesRawAndSanitizesPolicyAndCanceledCtxSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// 1. Raw payload isolation across attempts.
		req := &message.Envelope{Raw: []byte("hello")}
		attempts := 0
		h := retry.ClientInterceptor(retry.Policy{
			MaxAttempts:        3,
			InitialBackoff:     300 * time.Millisecond,
			MaxBackoff:         100 * time.Millisecond, // clamped up to InitialBackoff (300ms)
			JitterFraction:     -5.0,                   // clamped to 0 (deterministic)
			AllowNonIdempotent: true,
		}).WrapUnary(func(_ context.Context, r *message.Envelope) (*message.Envelope, error) {
			attempts++
			if string(r.Raw) != "hello" {
				t.Errorf("attempt %d observed mutated Raw=%q", attempts, string(r.Raw))
			}
			r.Raw[0] = 'X'
			if attempts < 2 {
				return nil, errors.New(errors.CodeUnavailable, "flaky").WithRetryable(true)
			}
			return &message.Envelope{}, nil
		})
		start := time.Now()
		if _, err := h(t.Context(), req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(req.Raw) != "hello" {
			t.Fatalf("caller Raw slice mutated: %q", string(req.Raw))
		}
		if elapsed := time.Since(start); elapsed != 300*time.Millisecond {
			t.Fatalf("expected MaxBackoff clamped to InitialBackoff (300ms), got %v", elapsed)
		}

		// 2. NaN, -Inf, +Inf, and >1 JitterFraction clamp cleanly without producing negative/NaN durations.
		for _, jf := range []float64{math.NaN(), math.Inf(-1), math.Inf(1), 10.0} {
			_, n, err := runRetry(t, t.Context(), retry.Policy{
				MaxAttempts:    2,
				InitialBackoff: 20 * time.Millisecond,
				MaxBackoff:     20 * time.Millisecond,
				JitterFraction: jf,
			}, 1, 0, nil)
			if err != nil || n != 2 {
				t.Fatalf("jitter=%v failed: attempts=%d err=%v", jf, n, err)
			}
		}

		// 3. Context canceled during attempt returns CodeCanceled immediately before allocating backoff timer.
		ctx, cancel := context.WithCancel(t.Context())
		hCancel := retry.ClientInterceptor(retry.Policy{
			MaxAttempts:        3,
			InitialBackoff:     5 * time.Second,
			AllowNonIdempotent: true,
		}).WrapUnary(func(_ context.Context, _ *message.Envelope) (*message.Envelope, error) {
			cancel()
			return nil, errors.New(errors.CodeUnavailable, "transient").WithRetryable(true)
		})
		t0 := time.Now()
		_, err := hCancel(ctx, &message.Envelope{})
		if errors.CodeOf(err) != errors.CodeCanceled || time.Since(t0) != 0 {
			t.Fatalf("expected immediate CodeCanceled without backoff wait, got err=%v elapsed=%v", err, time.Since(t0))
		}
	})
}

func TestRetryDescriptorPerAttemptTimeoutReloadAndSchemaSynctest(t *testing.T) {
	t.Parallel()

	desc := retry.Descriptor()
	if desc.Ref.Kind != plugin.KindFilter || desc.Ref.Name != "retry" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{
		"max_attempts",
		"initial_backoff",
		"max_backoff",
		"multiplier",
		"jitter_fraction",
		"max_retry_after",
		"per_attempt_timeout",
	} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	// Strict config validation rejects bare non-zero durations, negative values, and out-of-range ratios.
	for _, bad := range []map[string]any{
		{"max_attempts": -1},
		{"max_attempts": "many"},
		{"initial_backoff": 100},
		{"initial_backoff": "-10ms"},
		{"max_backoff": 2000},
		{"max_retry_after": 60},
		{"per_attempt_timeout": 50},
		{"per_attempt_timeout": "-5ms"},
		{"multiplier": 0.5},
		{"jitter_fraction": 1.2},
		{"jitter_fraction": -0.1},
		{"allow_non_idempotent": "yes"},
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
			config.FieldMeta{Path: "interceptor.retry.max_attempts", Type: "integer", Mutability: config.MutabilityDynamic},
			config.FieldMeta{Path: "interceptor.retry.initial_backoff", Type: "duration", Mutability: config.MutabilityDynamic},
			config.FieldMeta{Path: "interceptor.retry.per_attempt_timeout", Type: "duration", Mutability: config.MutabilityDynamic},
			config.FieldMeta{Path: "interceptor.retry.jitter_fraction", Type: "string", Mutability: config.MutabilityDynamic},
		)
		cfg.SetDefault("interceptor.retry.max_attempts", 3)
		cfg.SetDefault("interceptor.retry.initial_backoff", "20ms")
		cfg.SetDefault("interceptor.retry.per_attempt_timeout", "50ms")
		cfg.SetDefault("interceptor.retry.jitter_fraction", "0")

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
			t.Fatalf("expected StageClientLogical retry filter at PriorityRetry, got %+v", specs)
		}

		// Attempt 1 stalls past per_attempt_timeout (50ms); attempt 2 succeeds after 20ms backoff.
		attempts := 0
		h := cli.LogicalFilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageClientLogical}, func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			attempts++
			if attempts == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &message.Envelope{Body: "ok"}, nil
		})
		idemCtx := client.ContextWithIdempotent(t.Context(), true)
		start := time.Now()
		resp, err := h(idemCtx, &message.Envelope{})
		if err != nil || resp.Body != "ok" || attempts != 2 {
			t.Fatalf("expected success on 2nd attempt after per-attempt timeout, attempts=%d err=%v", attempts, err)
		}
		if elapsed := time.Since(start); elapsed != 70*time.Millisecond {
			t.Fatalf("expected 50ms attempt1 + 20ms backoff = 70ms, got %v", elapsed)
		}

		// Reload max_attempts down to 1 -> fails on first attempt without retrying.
		if err := a.Reload(t.Context(), func(draft *config.Store) error {
			draft.SetOverride("interceptor.retry.max_attempts", 1)
			return nil
		}); err != nil {
			t.Fatalf("App.Reload: %v", err)
		}
		attempts = 0
		_, err = h(idemCtx, &message.Envelope{})
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded || attempts != 1 {
			t.Fatalf("expected 1 attempt after Reload, got attempts=%d err=%v", attempts, err)
		}

		// FilterFactory per-rule instantiation & Reload.
		inst, _ := a.Resolve(desc.Ref)
		ff := inst.(plugin.FilterFactory)
		rf, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
			"max_attempts":    2,
			"initial_backoff": "15ms",
			"jitter_fraction": 0,
		}))
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		if err := rf.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{
			"max_attempts":    4,
			"initial_backoff": "10ms",
			"jitter_fraction": 0,
		})); err != nil {
			t.Fatalf("rf.Reload: %v", err)
		}
		ruleCalls := 0
		_, err = rf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			ruleCalls++
			if ruleCalls < 4 {
				return nil, errors.New(errors.CodeUnavailable, "flaky").WithRetryable(true)
			}
			return &message.Envelope{}, nil
		})(idemCtx, &message.Envelope{})
		if err != nil || ruleCalls != 4 {
			t.Fatalf("expected 4 attempts on reloaded factory filter, calls=%d err=%v", ruleCalls, err)
		}
		_ = rf.(plugin.Stopper).Stop(t.Context())
	})
}

