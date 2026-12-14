package argostest

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

// FaultRule specifies programmable fault injection behavior for a target operation.
type FaultRule struct {
	Service   string
	Method    string
	Delay     time.Duration
	Err       error
	FailFirst int64 // When > 0, injects Err only for the first FailFirst calls, then succeeds.
}

// FaultInterceptor injects deterministic latency or errors for testing resilience policies.
type FaultInterceptor struct {
	rules []FaultRule
	calls atomic.Int64
}

// NewFaultInterceptor creates a FaultInterceptor matching rules in order.
func NewFaultInterceptor(rules ...FaultRule) *FaultInterceptor {
	return &FaultInterceptor{rules: rules}
}

func (f *FaultInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		n := f.calls.Add(1)
		for _, rule := range f.rules {
			if !matchFault(rule, req.Service, req.Method) {
				continue
			}
			if rule.Delay > 0 {
				timer := time.NewTimer(rule.Delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, errors.From(ctx.Err())
				}
			}
			if rule.Err != nil {
				if rule.FailFirst == 0 || n <= rule.FailFirst {
					return nil, rule.Err
				}
			}
		}
		return next(ctx, req)
	}
}

func (f *FaultInterceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		if err := next(ctx, s); err != nil {
			return err
		}
		return nil
	}
}

func matchFault(rule FaultRule, service, method string) bool {
	if rule.Service != "" && rule.Service != "*" && rule.Service != service {
		return false
	}
	if rule.Method != "" && rule.Method != "*" && rule.Method != method {
		return false
	}
	return true
}
