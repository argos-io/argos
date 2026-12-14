// Package hedging implements idempotency-guarded speculative request hedging
// for Client Logical Call pipelines.
package hedging

import (
	"context"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

// Policy configures speculative hedging attempts and trigger stagger delay.
type Policy struct {
	MaxAttempts        int           // Total concurrent/staggered attempts allowed (>= 1).
	Delay              time.Duration // Wait time before launching the next hedged attempt.
	AllowNonIdempotent bool
}

type outcome struct {
	resp *message.Envelope
	err  error
}

// ClientInterceptor returns a Logical Call pipeline.Interceptor applying Policy.
func ClientInterceptor(policy Policy) pipeline.Interceptor {
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 2
	}
	if policy.Delay <= 0 {
		policy.Delay = 100 * time.Millisecond
	}

	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				idempotent, _ := client.IdempotentFromContext(ctx)
				if (!idempotent && !policy.AllowNonIdempotent) || policy.MaxAttempts == 1 {
					return next(ctx, req)
				}

				hedgeCtx, cancelHedge := context.WithCancel(ctx)
				defer cancelHedge()

				ch := make(chan outcome, policy.MaxAttempts)
				launch := func() {
					attemptReq := req
					if req != nil {
						attemptReq = req.Clone()
					}
					go func() {
						resp, err := next(hedgeCtx, attemptReq)
						ch <- outcome{resp: resp, err: err}
					}()
				}

				launched := 1
				completed := 0
				var lastErr error
				launch()

				for completed < policy.MaxAttempts {
					var timerCh <-chan time.Time
					var timer *time.Timer
					if launched < policy.MaxAttempts {
						timer = time.NewTimer(policy.Delay)
						timerCh = timer.C
					}
					select {
					case res := <-ch:
						if timer != nil {
							timer.Stop()
						}
						completed++
						if res.err == nil {
							cancelHedge()
							return res.resp, nil
						}
						lastErr = res.err
						if !errors.IsRetryable(res.err) {
							cancelHedge()
							return nil, res.err
						}
						// If an in-flight retryable attempt failed early and another isn't started yet, trigger immediately.
						if launched == completed && launched < policy.MaxAttempts {
							launched++
							launch()
						}
					case <-timerCh:
						launched++
						launch()
					case <-ctx.Done():
						if timer != nil {
							timer.Stop()
						}
						cancelHedge()
						return nil, errors.From(ctx.Err())
					}
				}
				return nil, lastErr
			}
		},
	}
}
