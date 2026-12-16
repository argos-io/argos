package retry_test

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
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
