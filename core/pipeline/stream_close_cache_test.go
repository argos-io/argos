package pipeline_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
)

type closeTrackingStream struct {
	ctx    context.Context
	closed bool
}

func (c *closeTrackingStream) Context() context.Context          { return c.ctx }
func (c *closeTrackingStream) Meta() message.Metadata            { return nil }
func (c *closeTrackingStream) Session() message.SessionView      { return nil }
func (c *closeTrackingStream) Send(*message.Envelope) error      { return nil }
func (c *closeTrackingStream) Recv() (*message.Envelope, error)  { return nil, nil }
func (c *closeTrackingStream) CloseSend() error                  { return nil }
func (c *closeTrackingStream) Close() error                      { c.closed = true; return nil }

func TestWrappedStreamsForwardCloseAndResolveClonesCachedSlice(t *testing.T) {
	t.Parallel()

	base := &closeTrackingStream{ctx: context.Background()}
	childCtx := context.WithValue(base.ctx, struct{}{}, "v")
	wrapped := pipeline.WithStreamContext(base, childCtx)

	hf := pipeline.HookFilter{
		OnSend: func(_ context.Context, msg *message.Envelope) (*message.Envelope, error) {
			return msg, nil
		},
	}
	var observed pipeline.Stream
	_ = hf.WrapStream(func(_ context.Context, s pipeline.Stream) error {
		observed = s
		return nil
	})(childCtx, wrapped)

	cl, ok := observed.(interface{ Close() error })
	if !ok {
		t.Fatalf("expected hooked+ctx stream to implement io.Closer")
	}
	if err := cl.Close(); err != nil || !base.closed {
		t.Fatalf("Close was not forwarded to underlying stream: closed=%v err=%v", base.closed, err)
	}

	// Mutating the slice returned by FilterChain.Resolve must not corrupt the snapshot cache.
	ic1 := pipeline.FuncInterceptor{}
	ic2 := pipeline.FuncInterceptor{}
	chain := pipeline.NewFilterChain(
		pipeline.FilterSpec{Name: "a", Priority: 10, Interceptor: ic1},
		pipeline.FilterSpec{Name: "b", Priority: 20, Interceptor: ic2},
	)
	op := &contract.Operation{Service: "svc", Name: "Op"}
	info := pipeline.CallInfo{Stage: pipeline.StageServer, Service: " /svc/ ", Method: " /Op ", Operation: op}

	res1 := chain.Resolve(info)
	if len(res1) != 2 {
		t.Fatalf("expected 2 interceptors, got %d", len(res1))
	}
	res1[0] = nil

	res2 := chain.Resolve(pipeline.CallInfo{Stage: pipeline.StageServer, Service: "svc", Method: "Op", Operation: op})
	if len(res2) != 2 || res2[0] == nil {
		t.Fatalf("mutating Resolve slice corrupted cached FilterChain snapshot: %+v", res2)
	}
}
