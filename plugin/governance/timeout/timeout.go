// Package timeout implements cascading deadline propagation (Client side)
// and inbound deadline clamping (Server side) interceptors.
package timeout

import (
	"context"
	"math"
	"strconv"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

// ClientInterceptor propagates context deadlines into Envelope.Meta and enforces defaultTimeout.
func ClientInterceptor(defaultTimeout time.Duration) pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var cancel context.CancelFunc
				dl, ok := ctx.Deadline()
				if !ok && defaultTimeout > 0 {
					ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
					defer cancel()
					dl, ok = ctx.Deadline()
				}
				if ok {
					rem := time.Until(dl)
					if rem <= 0 {
						return nil, errors.New(errors.CodeDeadlineExceeded, "request deadline already exceeded before send")
					}
					ms := rem.Milliseconds()
					if ms <= 0 {
						ms = 1
					}
					req.Meta = message.EnsureMetadata(req.Meta)
					req.Meta.Set(message.MetaDeadline, strconv.FormatInt(ms, 10))
				}
				return next(ctx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				if _, ok := ctx.Deadline(); !ok && defaultTimeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
					defer cancel()
				}
				return next(ctx, s)
			}
		},
	}
}

// ServerInterceptor parses propagated deadlines from Envelope.Meta and clamps them to [0, maxTimeout].
func ServerInterceptor(defaultTimeout, maxTimeout time.Duration) pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				applied := defaultTimeout
				if raw := req.Meta.Get(message.MetaDeadline); raw != "" {
					ms, err := strconv.ParseInt(raw, 10, 64)
					if err != nil {
						return nil, errors.Newf(errors.CodeInvalidArgument, "invalid propagated deadline %q", raw)
					}
					if ms == 0 {
						return nil, errors.New(errors.CodeDeadlineExceeded, "propagated deadline expired")
					}
					if d, ok := millisToDuration(ms); ok {
						applied = d
					}
				}
				if maxTimeout > 0 && (applied <= 0 || applied > maxTimeout) {
					applied = maxTimeout
				}
				if applied > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, applied)
					defer cancel()
				}
				return next(ctx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				applied := defaultTimeout
				if raw := s.Meta().Get(message.MetaDeadline); raw != "" {
					if ms, err := strconv.ParseInt(raw, 10, 64); err == nil {
						if ms == 0 {
							return errors.New(errors.CodeDeadlineExceeded, "propagated deadline expired")
						}
						if d, ok := millisToDuration(ms); ok {
							applied = d
						}
					}
				}
				if maxTimeout > 0 && (applied <= 0 || applied > maxTimeout) {
					applied = maxTimeout
				}
				if applied > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, applied)
					defer cancel()
				}
				return next(ctx, s)
			}
		},
	}
}

// maxMillis is the largest millisecond count representable as a time.Duration.
const maxMillis = int64(math.MaxInt64 / int64(time.Millisecond))

// millisToDuration converts a propagated millisecond budget into a time.Duration.
// Negative values are malformed and ignored (ok=false, so the server default applies);
// values beyond the time.Duration range are clamped instead of overflowing into a
// negative or tiny timeout. The result is still subject to the server maxTimeout clamp.
func millisToDuration(ms int64) (time.Duration, bool) {
	if ms < 0 {
		return 0, false
	}
	if ms > maxMillis {
		ms = maxMillis
	}
	return time.Duration(ms) * time.Millisecond, true
}
