package pipeline_test

import (
	"context"
	"io"
	"slices"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
)

type ctxKey string

const testKey ctxKey = "test-key"

type mockStream struct {
	ctx  context.Context
	meta message.Metadata
	sess message.SessionView
	in   []*message.Envelope
	out  []*message.Envelope
}

func (m *mockStream) Context() context.Context     { return m.ctx }
func (m *mockStream) Meta() message.Metadata       { return m.meta }
func (m *mockStream) Session() message.SessionView { return m.sess }
func (m *mockStream) CloseSend() error             { return nil }
func (m *mockStream) Send(msg *message.Envelope) error {
	m.out = append(m.out, msg)
	return nil
}
func (m *mockStream) Recv() (*message.Envelope, error) {
	if len(m.in) == 0 {
		return nil, io.EOF
	}
	msg := m.in[0]
	m.in = m.in[1:]
	return msg, nil
}

func TestMatcherAllDimensionsAndGlobs(t *testing.T) {
	t.Parallel()

	info := pipeline.CallInfo{
		Stage:    pipeline.StageServer,
		Protocol: "connect",
		Service:  "acme.order.v1.OrderService",
		Method:   "DeleteOrder",
		Pattern:  message.PatternUnary,
		Operation: &contract.Operation{
			Service:    "acme.order.v1.OrderService",
			Name:       "DeleteOrder",
			Pattern:    contract.PatternUnary,
			SideEffect: contract.SideEffectDestructive,
		},
		Endpoint: &naming.Endpoint{ID: "ep-1", Address: "10.0.0.1:8080"},
		Attempt:  2,
	}

	mAll := pipeline.Matcher{
		Services:       []string{"acme.order.*"},
		Methods:        []string{"/acme.order.v1.OrderService/Delete*"},
		ExcludeMethods: []string{"*/*Health*"},
		Protocols:      []string{"CONNECT", "grpc"},
		Patterns:       []string{"unary"},
		SideEffects:    []string{"destructive"},
	}
	if !mAll.Matches(info) {
		t.Fatalf("expected matcher to match %+v", info)
	}

	exMatcher := pipeline.Matcher{
		Services:       []string{"acme.order.*"},
		ExcludeMethods: []string{"*/DeleteOrder"},
	}
	if exMatcher.Matches(info) {
		t.Fatalf("expected exclude_methods to block DeleteOrder")
	}

	seMismatch := pipeline.Matcher{SideEffects: []string{"read_only"}}
	if seMismatch.Matches(info) {
		t.Fatalf("expected side_effects mismatch")
	}
}

func TestFilterChainCacheReloadAndStreamContextSync(t *testing.T) {
	t.Parallel()

	var log []string
	first := pipeline.HookFilter{
		Before: func(ctx context.Context, req *message.Envelope) (context.Context, error) {
			info, ok := pipeline.CallInfoFromContext(ctx)
			if !ok || info.Endpoint == nil || info.Attempt != 1 {
				t.Fatalf("expected CallInfo in Unary Before hook, got ok=%v info=%+v", ok, info)
			}
			log = append(log, "first-before")
			return context.WithValue(ctx, testKey, "v1"), nil
		},
		After: func(ctx context.Context, _ *message.Envelope, resp *message.Envelope, err error) (*message.Envelope, error) {
			log = append(log, "first-after:"+ctx.Value(testKey).(string))
			return resp, err
		},
		OnStreamStart: func(ctx context.Context, _ pipeline.Stream) (context.Context, error) {
			log = append(log, "stream-start")
			return context.WithValue(ctx, testKey, "stream-val"), nil
		},
		OnRecv: func(ctx context.Context, msg *message.Envelope, err error) (*message.Envelope, error) {
			if err == nil && ctx.Value(testKey) != "stream-val" {
				t.Fatalf("expected stream context in OnRecv, got %v", ctx.Value(testKey))
			}
			log = append(log, "on-recv")
			return msg, err
		},
		OnSend: func(ctx context.Context, msg *message.Envelope) (*message.Envelope, error) {
			if ctx.Value(testKey) != "stream-val" {
				t.Fatalf("expected stream context in OnSend, got %v", ctx.Value(testKey))
			}
			log = append(log, "on-send")
			return msg, nil
		},
		OnStreamEnd: func(_ context.Context, _ pipeline.Stream, err error) error {
			log = append(log, "stream-end")
			return err
		},
	}
	second := pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				if ctx.Value(testKey) != "v1" {
					t.Fatalf("expected upstream value v1, got %v", ctx.Value(testKey))
				}
				log = append(log, "second")
				return next(ctx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				if s.Context().Value(testKey) != "stream-val" {
					t.Fatalf("expected Stream.Context() synced automatically to upstream ctx, got %v", s.Context().Value(testKey))
				}
				return next(context.WithValue(ctx, testKey, "stream-val-2"), s)
			}
		},
	}

	specs := []pipeline.FilterSpec{
		{Name: "second", Priority: 200, Stages: []pipeline.Stage{pipeline.StageClientAttempt}, Interceptor: second},
		{Name: "first", Priority: 100, Stages: []pipeline.Stage{pipeline.StageClientAttempt}, Match: pipeline.Matcher{SideEffects: []string{"destructive"}}, Interceptor: first},
	}
	pipeline.SortFilterSpecs(specs)
	chain := pipeline.NewFilterChain(specs...)

	info := pipeline.CallInfo{
		Stage:     pipeline.StageClientAttempt,
		Protocol:  "grpc",
		Service:   "acme.Svc",
		Method:    "Purge",
		Pattern:   message.PatternUnary,
		Operation: &contract.Operation{Service: "acme.Svc", Name: "Purge", SideEffect: contract.SideEffectDestructive},
		Endpoint:  &naming.Endpoint{ID: "node-a", Address: "127.0.0.1:9000"},
		Attempt:   1,
	}
	ctx := pipeline.WithCallInfo(t.Context(), info)

	// Hit twice to exercise compiled filter cache.
	for range 2 {
		h := chain.WrapUnary(info, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
			log = append(log, "biz")
			return &message.Envelope{Body: "done"}, nil
		})
		resp, err := h(ctx, &message.Envelope{Service: "acme.Svc", Method: "Purge"})
		if err != nil || resp.Body != "done" {
			t.Fatalf("unexpected unary result: resp=%+v err=%v", resp, err)
		}
	}

	// Stream test verifying ApplyStream syncs s.Context() without manual WithStreamContext.
	st := &mockStream{ctx: ctx, in: []*message.Envelope{{Body: "m1"}}}
	sh := chain.WrapStream(info, func(ctx context.Context, s pipeline.Stream) error {
		if s.Context().Value(testKey) != "stream-val-2" {
			t.Fatalf("expected final handler s.Context() == stream-val-2, got %v", s.Context().Value(testKey))
		}
		m, err := s.Recv()
		if err != nil {
			return err
		}
		return s.Send(m)
	})
	if err := sh(ctx, st); err != nil {
		t.Fatalf("stream failed: %v", err)
	}

	want := []string{
		"first-before", "second", "biz", "first-after:v1",
		"first-before", "second", "biz", "first-after:v1",
		"stream-start", "on-recv", "on-send", "stream-end",
	}
	if !slices.Equal(log, want) {
		t.Fatalf("unexpected execution log:\n got: %v\nwant: %v", log, want)
	}

	// Before abort short-circuits without calling next or After.
	aborted := pipeline.HookFilter{
		Before: func(context.Context, *message.Envelope) (context.Context, error) {
			return nil, errors.New(errors.CodePermissionDenied, "blocked")
		},
		After: func(context.Context, *message.Envelope, *message.Envelope, error) (*message.Envelope, error) {
			t.Fatalf("After must not run when Before aborts")
			return nil, nil
		},
	}
	chain.Replace(pipeline.FilterSpec{Name: "abort", Stages: []pipeline.Stage{pipeline.StageClientAttempt}, Interceptor: aborted})
	_, err := chain.WrapUnary(info, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		t.Fatalf("handler must not run when Before aborts")
		return nil, nil
	})(ctx, &message.Envelope{})
	if errors.CodeOf(err) != errors.CodePermissionDenied {
		t.Fatalf("expected CodePermissionDenied, got %v", err)
	}
}
