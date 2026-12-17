package argostest

import (
	"context"
	"slices"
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
	FailFirst int64 // When > 0, injects Err only for the first FailFirst matching calls, then succeeds.
}

// FaultInterceptor injects deterministic latency or errors for testing resilience policies.
type FaultInterceptor struct {
	rules  []FaultRule
	counts []atomic.Int64
}

// NewFaultInterceptor creates a FaultInterceptor matching rules in order.
func NewFaultInterceptor(rules ...FaultRule) *FaultInterceptor {
	return &FaultInterceptor{
		rules:  slices.Clone(rules),
		counts: make([]atomic.Int64, len(rules)),
	}
}

func (f *FaultInterceptor) inject(ctx context.Context, service, method string) error {
	for i, rule := range f.rules {
		if !matchFault(rule, service, method) {
			continue
		}
		n := f.counts[i].Add(1)
		if rule.Delay > 0 {
			timer := time.NewTimer(rule.Delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return errors.From(ctx.Err())
			}
		}
		if rule.Err != nil {
			if rule.FailFirst <= 0 || n <= rule.FailFirst {
				return rule.Err
			}
		}
	}
	return nil
}

func (f *FaultInterceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		var service, method string
		if req != nil {
			service, method = req.Service, req.Method
		} else {
			ci, _ := pipeline.CallInfoFromContext(ctx)
			service, method = ci.Service, ci.Method
		}
		if err := f.inject(ctx, service, method); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (f *FaultInterceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		ci, _ := pipeline.CallInfoFromContext(ctx)
		if err := f.inject(ctx, ci.Service, ci.Method); err != nil {
			return err
		}
		return next(ctx, s)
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
