package client_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
)

type recordingAttemptTr struct {
	heads []transport.StreamHead
}

func (t *recordingAttemptTr) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "packet only")
}
func (t *recordingAttemptTr) OpenPacketStream(_ context.Context, _ transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	t.heads = append(t.heads, head.Clone())
	return &mockClientPS{ctx: context.Background(), resp: make(chan *transport.Packet, 4)}, nil
}
func (t *recordingAttemptTr) IsSingleSession() bool       { return false }
func (t *recordingAttemptTr) Close(context.Context) error { return nil }

func TestDoStreamAttemptMetaMutationIsolatedAcrossRetries(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	tr := &recordingAttemptTr{}

	retryFilter := pipeline.FilterSpec{
		Name: "retry-once",
		Interceptor: pipeline.FuncInterceptor{
			Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
				return func(ctx context.Context, s pipeline.Stream) error {
					err := next(ctx, s)
					if err != nil && errors.IsRetryable(err) {
						return next(ctx, s)
					}
					return err
				}
			},
		},
	}

	attemptMetaFilter := pipeline.FilterSpec{
		Name: "attempt-meta",
		Interceptor: pipeline.FuncInterceptor{
			Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
				return func(ctx context.Context, s pipeline.Stream) error {
					n := attempts.Add(1)
					if n == 1 {
						// Must not deadlock before dial, and must NOT leak into attempt 2.
						s.Meta().Set("x-only-first", "yes")
						return errors.New(errors.CodeUnavailable, "fail first attempt").WithRetryable(true)
					}
					if s.Meta().Get("x-only-first") != "" {
						t.Fatalf("attempt 1 metadata leaked into attempt 2: %v", s.Meta())
					}
					s.Meta().Set("x-attempt", "2")
					return next(ctx, s)
				}
			},
		},
	}

	cli := client.New(
		client.WithTarget("demo.Svc"),
		client.WithTransport(tr),
		client.WithProtocol(cliTestProto{}),
		client.WithSelector(&naming.Selector{Registry: staticReg{}}),
		client.WithLogicalFilters(retryFilter),
		client.WithAttemptFilters(attemptMetaFilter),
	)

	err := cli.DoStream(t.Context(), "demo.Svc", "Chat", message.Metadata{"x-base": {"1"}}, func(ctx context.Context, s pipeline.Stream) error {
		return s.Send(&message.Envelope{Body: "hi"})
	})
	if err != nil {
		t.Fatalf("DoStream failed: %v", err)
	}
	if len(tr.heads) != 1 {
		t.Fatalf("expected only attempt 2 to dial after attempt 1 failed in interceptor, got %d dials", len(tr.heads))
	}
	if tr.heads[0].Headers.Get("x-attempt") != "2" {
		t.Fatalf("attempt 2 header missing on wire: %v", tr.heads[0].Headers)
	}
	if tr.heads[0].Headers.Get("x-only-first") != "" {
		t.Fatalf("attempt 1 header leaked onto wire: %v", tr.heads[0].Headers)
	}
}
