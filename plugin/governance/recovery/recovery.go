// Package recovery provides a panic-recovery pipeline.Interceptor converting
// unexpected panics into canonical CodeInternal errors without crashing the process.
package recovery

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

// Interceptor recovers panics in Unary and Stream handlers.
type Interceptor struct {
	Logger *slog.Logger
}

func New(logger *slog.Logger) *Interceptor {
	return &Interceptor{Logger: logger}
}

func (r *Interceptor) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (resp *message.Envelope, err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = r.handlePanic(ctx, req.FullMethod(), rec)
				resp = nil
			}
		}()
		return next(ctx, req)
	}
}

func (r *Interceptor) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = r.handlePanic(ctx, "stream", rec)
			}
		}()
		return next(ctx, s)
	}
}

func (r *Interceptor) handlePanic(ctx context.Context, target string, rec any) error {
	if r.Logger != nil {
		r.Logger.ErrorContext(ctx, "argos handler panic recovered",
			slog.String("target", target),
			slog.String("panic", fmt.Sprint(rec)),
			slog.String("stack", string(debug.Stack())),
		)
	}
	return errors.Newf(errors.CodeInternal, "internal error processing %s", target).
		WithDomain(errors.DomainFramework)
}
