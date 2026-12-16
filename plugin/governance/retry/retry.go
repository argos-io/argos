// Package retry implements idempotency-guarded exponential-backoff retries
// for Client Logical Call pipelines.
package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

// Policy configures automatic retry behavior.
type Policy struct {
	MaxAttempts        int // Total attempts including the initial try (>= 1).
	InitialBackoff     time.Duration
	MaxBackoff         time.Duration
	Multiplier         float64
	JitterFraction     float64 // 0 disables jitter (useful for deterministic tests).
	AllowNonIdempotent bool
	// MaxRetryAfter caps server-provided RetryAfter hints (default 1m) so a hostile or
	// buggy peer cannot park the caller indefinitely.
	MaxRetryAfter time.Duration
}

// DefaultMaxRetryAfter is applied when Policy.MaxRetryAfter is not positive.
const DefaultMaxRetryAfter = time.Minute

// ClientInterceptor returns a Logical Call pipeline.Interceptor applying Policy.
func ClientInterceptor(policy Policy) pipeline.Interceptor {
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 1
	}
	if policy.InitialBackoff <= 0 {
		policy.InitialBackoff = 50 * time.Millisecond
	}
	if policy.MaxBackoff <= 0 {
		policy.MaxBackoff = 2 * time.Second
	}
	if policy.Multiplier < 1.0 || math.IsNaN(policy.Multiplier) {
		policy.Multiplier = 2.0
	}
	if policy.MaxRetryAfter <= 0 {
		policy.MaxRetryAfter = DefaultMaxRetryAfter
	}

	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				idempotent, _ := client.IdempotentFromContext(ctx)
				if !idempotent && !policy.AllowNonIdempotent {
					return next(ctx, req)
				}

				var lastErr error
				for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
					// Each attempt gets its own Meta so per-attempt interceptors mutating
					// metadata downstream cannot leak values into subsequent attempts.
					resp, err := next(ctx, attemptRequest(req))
					if err == nil {
						return resp, nil
					}
					lastErr = err
					if attempt == policy.MaxAttempts || !errors.IsRetryable(err) {
						return nil, err
					}

					delay := computeBackoff(policy, attempt, err)
					if dl, ok := ctx.Deadline(); ok {
						if time.Until(dl) <= delay {
							return nil, lastErr
						}
					}
					timer := time.NewTimer(delay)
					select {
					case <-timer.C:
					case <-ctx.Done():
						timer.Stop()
						return nil, errors.From(ctx.Err())
					}
				}
				return nil, lastErr
			}
		},
	}
}

func attemptRequest(req *message.Envelope) *message.Envelope {
	if req == nil {
		return nil
	}
	cp := *req
	if req.Meta != nil {
		cp.Meta = req.Meta.Clone()
	}
	return &cp
}

// computeBackoff returns the wait before the next attempt. The exponential term is
// clamped to MaxBackoff in the float domain (before converting to time.Duration, which
// would otherwise overflow to a negative delay), jitter is applied to the backoff, and
// only then is a server RetryAfter hint (capped at MaxRetryAfter) enforced as a floor,
// guaranteeing wait >= min(RetryAfter, MaxRetryAfter).
func computeBackoff(p Policy, attempt int, err error) time.Duration {
	exp := float64(p.InitialBackoff) * math.Pow(p.Multiplier, float64(attempt-1))
	delay := p.MaxBackoff
	if !math.IsNaN(exp) && exp < float64(p.MaxBackoff) {
		delay = time.Duration(exp)
	}
	if p.JitterFraction > 0 {
		jitterRange := float64(delay) * p.JitterFraction
		delta := (rand.Float64()*2 - 1) * jitterRange
		delay = durationFromFloat(float64(delay) + delta)
	}
	if ae := errors.From(err); ae != nil && ae.RetryAfter > 0 {
		floor := min(ae.RetryAfter, p.MaxRetryAfter)
		if floor > delay {
			delay = floor
		}
	}
	return delay
}

func durationFromFloat(f float64) time.Duration {
	switch {
	case math.IsNaN(f) || f <= 0:
		return 0
	case f >= float64(math.MaxInt64):
		return time.Duration(math.MaxInt64)
	default:
		return time.Duration(f)
	}
}
