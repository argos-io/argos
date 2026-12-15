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
}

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
	if policy.Multiplier < 1.0 {
		policy.Multiplier = 2.0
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
					resp, err := next(ctx, req)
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

func computeBackoff(p Policy, attempt int, err error) time.Duration {
	exp := float64(p.InitialBackoff) * math.Pow(p.Multiplier, float64(attempt-1))
	delay := time.Duration(exp)
	if delay > p.MaxBackoff {
		delay = p.MaxBackoff
	}
	ae := errors.From(err)
	if ae != nil && ae.RetryAfter > delay {
		delay = ae.RetryAfter
	}
	if p.JitterFraction > 0 {
		jitterRange := float64(delay) * p.JitterFraction
		delta := (rand.Float64()*2 - 1) * jitterRange
		delay = time.Duration(math.Max(0, float64(delay)+delta))
	}
	return delay
}
