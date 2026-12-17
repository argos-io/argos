package timeout_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/governance/timeout"
)

func TestTimeoutPropagationAndServerClampSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cliItc := timeout.ClientInterceptor(200 * time.Millisecond)
		srvItc := timeout.ServerInterceptor(100*time.Millisecond, 150*time.Millisecond)

		var observedServerRemaining time.Duration
		srvHandler := srvItc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			dl, ok := ctx.Deadline()
			if !ok {
				return nil, errors.New(errors.CodeInternal, "missing clamped deadline")
			}
			observedServerRemaining = time.Until(dl)
			return &message.Envelope{Body: "ok"}, nil
		})

		// Client default timeout 200ms should be clamped to Server maxTimeout 150ms.
		cliHandler := cliItc.WrapUnary(srvHandler)
		if _, err := cliHandler(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("clamped timeout call failed: %v", err)
		}
		if observedServerRemaining != 150*time.Millisecond {
			t.Fatalf("expected server clamped remaining 150ms, got %v", observedServerRemaining)
		}

		// Tighter incoming budget (40ms) is preserved below Server default (100ms).
		req := &message.Envelope{Meta: message.Metadata{message.MetaDeadline: []string{strconv.Itoa(40)}}}
		if _, err := srvHandler(t.Context(), req); err != nil {
			t.Fatalf("tighter deadline call failed: %v", err)
		}
		if observedServerRemaining != 40*time.Millisecond {
			t.Fatalf("expected preserved 40ms budget, got %v", observedServerRemaining)
		}

		// Context expiration fires deterministically under virtual time
		slowHandler := srvItc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			select {
			case <-ctx.Done():
				return nil, errors.Wrap(errors.CodeDeadlineExceeded, "timed out", ctx.Err())
			case <-time.After(1 * time.Second):
				return &message.Envelope{Body: "late"}, nil
			}
		})
		_, err := slowHandler(t.Context(), &message.Envelope{Meta: message.Metadata{message.MetaDeadline: []string{"30"}}})
		if errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected CodeDeadlineExceeded, got %v", err)
		}
	})
}

func TestServerTimeoutHugeAndNegativeMillisSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var remaining time.Duration
		var hasDeadline bool
		probe := func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			var dl time.Time
			dl, hasDeadline = ctx.Deadline()
			remaining = time.Until(dl)
			return &message.Envelope{}, nil
		}
		withMeta := func(v string) *message.Envelope {
			return &message.Envelope{Meta: message.Metadata{message.MetaDeadline: []string{v}}}
		}

		// No server cap: a huge budget must not overflow into a negative / missing deadline.
		unbounded := timeout.ServerInterceptor(0, 0).WrapUnary(probe)
		for _, raw := range []string{"9223372036854775807", "9300000000000"} {
			if _, err := unbounded(t.Context(), withMeta(raw)); err != nil {
				t.Fatalf("huge budget %s rejected: %v", raw, err)
			}
			if !hasDeadline || remaining < 100*365*24*time.Hour {
				t.Fatalf("huge budget %s overflowed: hasDeadline=%v remaining=%v", raw, hasDeadline, remaining)
			}
		}

		// With a server cap: huge budgets clamp to maxTimeout; negative budgets fail with InvalidArgument.
		capped := timeout.ServerInterceptor(100*time.Millisecond, 150*time.Millisecond).WrapUnary(probe)
		if _, err := capped(t.Context(), withMeta("9223372036854775807")); err != nil || remaining != 150*time.Millisecond {
			t.Fatalf("expected huge budget clamped to 150ms, got remaining=%v err=%v", remaining, err)
		}
		if _, err := capped(t.Context(), withMeta("-5")); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected negative budget rejected with CodeInvalidArgument, got %v", err)
		}
		if _, err := capped(t.Context(), withMeta("not-an-int")); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected non-integer budget rejected with CodeInvalidArgument, got %v", err)
		}
		if _, err := capped(t.Context(), withMeta("0")); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected zero budget to be expired, got %v", err)
		}
	})
}

type fakeTimeoutStream struct {
	ctx  context.Context
	meta message.Metadata
}

func (f *fakeTimeoutStream) Context() context.Context         { return f.ctx }
func (f *fakeTimeoutStream) Meta() message.Metadata           { return f.meta }
func (f *fakeTimeoutStream) Session() message.SessionView     { return nil }
func (f *fakeTimeoutStream) Send(*message.Envelope) error     { return nil }
func (f *fakeTimeoutStream) Recv() (*message.Envelope, error) { return nil, nil }
func (f *fakeTimeoutStream) CloseSend() error                 { return nil }

func TestTimeoutStreamPropagationValidationAndContextNormalizationSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cliItc := timeout.ClientInterceptor(250 * time.Millisecond)
		srvItc := timeout.ServerInterceptor(100*time.Millisecond, 150*time.Millisecond)

		// 1. ClientInterceptor.Stream propagates MetaDeadline and ServerInterceptor.Stream clamps it.
		var sawMeta string
		var srvRem time.Duration
		srvStream := srvItc.WrapStream(func(ctx context.Context, s pipeline.Stream) error {
			sawMeta = s.Meta().Get(message.MetaDeadline)
			dl, ok := ctx.Deadline()
			if !ok {
				t.Fatal("missing clamped deadline on server stream ctx")
			}
			srvRem = time.Until(dl)
			return nil
		})
		cliStream := cliItc.WrapStream(srvStream)
		// Test with nil Meta() on stream to verify deadlineMetaStream wrapper as well.
		if err := cliStream(t.Context(), &fakeTimeoutStream{ctx: t.Context()}); err != nil {
			t.Fatalf("stream call failed: %v", err)
		}
		if sawMeta != "250" || srvRem != 150*time.Millisecond {
			t.Fatalf("expected propagated meta=250 clamped to 150ms, got meta=%q rem=%v", sawMeta, srvRem)
		}

		// 2. ClientInterceptor.Stream immediately rejects already-expired deadlines.
		expCtx, expCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Millisecond))
		defer expCancel()
		if err := cliStream(expCtx, &fakeTimeoutStream{ctx: expCtx}); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected immediate CodeDeadlineExceeded on expired client stream ctx, got %v", err)
		}

		// 3. ServerInterceptor.Stream rejects malformed/negative/zero x-argos-deadline-ms.
		for _, bad := range []string{"abc", "-1", "-100"} {
			err := srvStream(t.Context(), &fakeTimeoutStream{
				ctx:  t.Context(),
				meta: message.Metadata{message.MetaDeadline: {bad}},
			})
			if errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected CodeInvalidArgument for stream deadline %q, got %v", bad, err)
			}
		}
		if err := srvStream(t.Context(), &fakeTimeoutStream{
			ctx:  t.Context(),
			meta: message.Metadata{message.MetaDeadline: {"0"}},
		}); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected CodeDeadlineExceeded for stream deadline 0, got %v", err)
		}

		// 4. Raw context.DeadlineExceeded / context.Canceled from downstream handlers normalize to *errors.Error.
		rawTimeoutUnary := srvItc.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		_, uErr := rawTimeoutUnary(t.Context(), &message.Envelope{Meta: message.Metadata{message.MetaDeadline: {"10"}}})
		if ae, ok := uErr.(*errors.Error); !ok || ae.Code != errors.CodeDeadlineExceeded {
			t.Fatalf("expected canonical *errors.Error CodeDeadlineExceeded, got %T %v", uErr, uErr)
		}

		cCtx, cCancel := context.WithCancel(t.Context())
		rawCancelStream := cliItc.WrapStream(func(ctx context.Context, _ pipeline.Stream) error {
			cCancel()
			return ctx.Err()
		})
		sErr := rawCancelStream(cCtx, &fakeTimeoutStream{ctx: cCtx})
		if ae, ok := sErr.(*errors.Error); !ok || ae.Code != errors.CodeCanceled {
			t.Fatalf("expected canonical *errors.Error CodeCanceled, got %T %v", sErr, sErr)
		}
	})
}

func TestClientInterceptorClampingUnaryAndStreamSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cliItc := timeout.ClientInterceptor(200 * time.Millisecond)

		var unaryRem time.Duration
		var unaryMeta string
		uH := cliItc.WrapUnary(func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
			dl, ok := ctx.Deadline()
			if !ok {
				t.Fatal("missing deadline on unary ctx")
			}
			unaryRem = time.Until(dl)
			unaryMeta = req.Meta.Get(message.MetaDeadline)
			return &message.Envelope{}, nil
		})

		// 1. No parent deadline -> falls back to defaultTimeout (200ms).
		if _, err := uH(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("fallback call failed: %v", err)
		}
		if unaryRem != 200*time.Millisecond || unaryMeta != "200" {
			t.Fatalf("expected fallback 200ms / meta=200, got rem=%v meta=%q", unaryRem, unaryMeta)
		}

		// 2. Looser parent deadline (30s) -> clamped down to defaultTimeout (200ms).
		looseCtx, looseCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer looseCancel()
		if _, err := uH(looseCtx, &message.Envelope{}); err != nil {
			t.Fatalf("clamped unary call failed: %v", err)
		}
		if unaryRem != 200*time.Millisecond || unaryMeta != "200" {
			t.Fatalf("expected 30s clamped to 200ms / meta=200, got rem=%v meta=%q", unaryRem, unaryMeta)
		}

		// 3. Tighter parent deadline (50ms) -> preserved at 50ms.
		tightCtx, tightCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer tightCancel()
		if _, err := uH(tightCtx, &message.Envelope{}); err != nil {
			t.Fatalf("tighter unary call failed: %v", err)
		}
		if unaryRem != 50*time.Millisecond || unaryMeta != "50" {
			t.Fatalf("expected tighter 50ms preserved / meta=50, got rem=%v meta=%q", unaryRem, unaryMeta)
		}

		// 4. Stream clamping: looser parent 30s -> clamped to 200ms; tighter parent 50ms -> preserved at 50ms.
		var streamRem time.Duration
		var streamMeta string
		sH := cliItc.WrapStream(func(ctx context.Context, s pipeline.Stream) error {
			dl, ok := ctx.Deadline()
			if !ok {
				t.Fatal("missing deadline on stream ctx")
			}
			streamRem = time.Until(dl)
			streamMeta = s.Meta().Get(message.MetaDeadline)
			return nil
		})

		looseStreamCtx, looseStreamCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer looseStreamCancel()
		if err := sH(looseStreamCtx, &fakeTimeoutStream{ctx: looseStreamCtx}); err != nil {
			t.Fatalf("clamped stream call failed: %v", err)
		}
		if streamRem != 200*time.Millisecond || streamMeta != "200" {
			t.Fatalf("expected stream 30s clamped to 200ms / meta=200, got rem=%v meta=%q", streamRem, streamMeta)
		}

		tightStreamCtx, tightStreamCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer tightStreamCancel()
		if err := sH(tightStreamCtx, &fakeTimeoutStream{ctx: tightStreamCtx}); err != nil {
			t.Fatalf("tighter stream call failed: %v", err)
		}
		if streamRem != 50*time.Millisecond || streamMeta != "50" {
			t.Fatalf("expected stream tighter 50ms preserved / meta=50, got rem=%v meta=%q", streamRem, streamMeta)
		}
	})
}

func TestTimeoutDescriptorAppReloadFilterFactoryAndSchemaSynctest(t *testing.T) {
	t.Parallel()

	desc := timeout.Descriptor()
	if desc.Ref.Kind != plugin.KindFilter || desc.Ref.Name != "timeout" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"default_timeout", "max_timeout"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("ConfigSchema missing property %q", key)
		}
	}

	// Bare non-zero numbers and negative durations fail with CodeInvalidArgument.
	for _, bad := range []map[string]any{
		{"default_timeout": 500},
		{"default_timeout": "-1s"},
		{"max_timeout": 1000},
		{"max_timeout": "-5ms"},
		{"max_timeout": "invalid"},
	} {
		if _, err := desc.New(t.Context(), config.NewMapDecoder(bad), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected CodeInvalidArgument for %v, got %v", bad, err)
		}
	}

	synctest.Test(t, func(t *testing.T) {
		cat := plugin.NewCatalog()
		if err := cat.Register(desc); err != nil {
			t.Fatal(err)
		}

		cfg := config.NewStore()
		cfg.RegisterSchema(
			config.FieldMeta{Path: "interceptor.timeout.default_timeout", Type: "duration", Mutability: config.MutabilityDynamic},
			config.FieldMeta{Path: "interceptor.timeout.max_timeout", Type: "duration", Mutability: config.MutabilityDynamic},
		)
		cfg.SetDefault("interceptor.timeout.default_timeout", "300ms")
		cfg.SetDefault("interceptor.timeout.max_timeout", "150ms")

		srv := server.New()
		cli := client.New()
		a := app.FromConfig(cfg,
			app.WithCatalog(cat),
			app.WithEnabledPlugins(desc.Ref),
			app.WithServers(srv),
			app.WithClient("backend", cli),
		)
		if err := a.Start(t.Context()); err != nil {
			t.Fatalf("App.Start: %v", err)
		}
		defer func() { _ = a.Shutdown(t.Context()) }()

		// Verify FilterProvider attached StageClientLogical & StageServer at PriorityTimeout.
		srvSpecs := srv.FilterChain().Specs()
		cliSpecs := cli.LogicalFilterChain().Specs()
		if len(srvSpecs) != 1 || srvSpecs[0].Priority != pipeline.PriorityTimeout {
			t.Fatalf("expected server timeout filter at PriorityTimeout, got %+v", srvSpecs)
		}
		if len(cliSpecs) != 1 || cliSpecs[0].Priority != pipeline.PriorityTimeout {
			t.Fatalf("expected client logical timeout filter at PriorityTimeout, got %+v", cliSpecs)
		}

		// Client logical filter propagates 300ms, server filter clamps to 150ms.
		var observedRem time.Duration
		srvH := srv.FilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageServer}, func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			dl, _ := ctx.Deadline()
			observedRem = time.Until(dl)
			return &message.Envelope{}, nil
		})
		cliH := cli.LogicalFilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageClientLogical}, srvH)
		if _, err := cliH(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("call failed: %v", err)
		}
		if observedRem != 150*time.Millisecond {
			t.Fatalf("expected 150ms clamped budget, got %v", observedRem)
		}

		// Reload updates live budgets in place.
		if err := a.Reload(t.Context(), func(draft *config.Store) error {
			draft.SetOverride("interceptor.timeout.default_timeout", "80ms")
			draft.SetOverride("interceptor.timeout.max_timeout", "500ms")
			return nil
		}); err != nil {
			t.Fatalf("App.Reload: %v", err)
		}
		if _, err := cliH(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("reloaded call failed: %v", err)
		}
		if observedRem != 80*time.Millisecond {
			t.Fatalf("expected reloaded 80ms budget, got %v", observedRem)
		}

		// FilterFactory per-rule instantiation & Reload.
		inst, _ := a.Resolve(desc.Ref)
		ff := inst.(plugin.FilterFactory)
		ruleFilter, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
			"default_timeout": "45ms",
		}))
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		if err := ruleFilter.(plugin.Reloader).Reload(t.Context(), config.NewMapDecoder(map[string]any{
			"default_timeout": "25ms",
		})); err != nil {
			t.Fatalf("ruleFilter.Reload: %v", err)
		}
		var ruleRem time.Duration
		_, err = ruleFilter.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
			dl, _ := ctx.Deadline()
			ruleRem = time.Until(dl)
			return &message.Envelope{}, nil
		})(pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{Stage: pipeline.StageClientLogical}), &message.Envelope{})
		if err != nil || ruleRem != 25*time.Millisecond {
			t.Fatalf("expected per-rule reloaded 25ms, got rem=%v err=%v", ruleRem, err)
		}
		_ = ruleFilter.(plugin.Stopper).Stop(t.Context())
	})
}

