package recovery_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/governance/recovery"
)

func TestRecoveryInterceptorUnaryAndStream(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	rec := recovery.New(logger)

	h := rec.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		panic("boom unary")
	})
	_, err := h(t.Context(), &message.Envelope{Service: "s", Method: "m"})
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal, got %v", err)
	}
	if !strings.Contains(logBuf.String(), "boom unary") {
		t.Fatalf("expected panic message logged")
	}

	sh := rec.WrapStream(func(context.Context, pipeline.Stream) error {
		panic("boom stream")
	})
	streamCtx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{Service: "orders.v1.Order", Method: "Watch"})
	if err := sh(streamCtx, nil); errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal on stream panic, got %v", err)
	}
	if !strings.Contains(logBuf.String(), "orders.v1.Order/Watch") {
		t.Fatalf("expected CallInfo FullMethod in stream panic log, got %s", logBuf.String())
	}
}

type panickingStream struct {
	ctx        context.Context
	panicOn    string
	closeCount int
}

func (p *panickingStream) Context() context.Context     { return p.ctx }
func (p *panickingStream) Meta() message.Metadata       { return nil }
func (p *panickingStream) Session() message.SessionView { return nil }
func (p *panickingStream) Send(*message.Envelope) error {
	if p.panicOn == "send" {
		panic("send exploded")
	}
	return nil
}
func (p *panickingStream) Recv() (*message.Envelope, error) {
	if p.panicOn == "recv" {
		panic("recv exploded")
	}
	return &message.Envelope{}, nil
}
func (p *panickingStream) CloseSend() error {
	if p.panicOn == "closesend" {
		panic("closesend exploded")
	}
	return nil
}
func (p *panickingStream) Close() error {
	p.closeCount++
	if p.panicOn == "close" {
		panic("close exploded")
	}
	return nil
}

func TestRecoveryNilLoggerAndWrappedStreamOperations(t *testing.T) {
	t.Parallel()

	// 1. Nil logger in New(nil) and zero-value &Interceptor{} must not panic.
	for _, ic := range []*recovery.Interceptor{recovery.New(nil), {}} {
		if ic == recovery.New(nil) && ic.Logger == nil {
			t.Fatal("New(nil) should default Logger to slog.Default()")
		}
		_, err := ic.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			panic("nil-logger-boom")
		})(t.Context(), nil)
		if errors.CodeOf(err) != errors.CodeInternal {
			t.Fatalf("expected CodeInternal with nil logger, got %v", err)
		}
	}

	// 2. Wrapped stream recovers panics inside Send, Recv, CloseSend, and Close,
	// and implements Unwrap() pipeline.Stream.
	var logBuf bytes.Buffer
	rec := recovery.New(slog.New(slog.NewTextHandler(&logBuf, nil)))
	ctx := pipeline.WithCallInfo(t.Context(), pipeline.CallInfo{Service: "chat.v1.Room", Method: "Connect"})

	for _, op := range []string{"send", "recv", "closesend", "close"} {
		raw := &panickingStream{ctx: ctx, panicOn: op}
		err := rec.WrapStream(func(_ context.Context, s pipeline.Stream) error {
			u, ok := s.(interface{ Unwrap() pipeline.Stream })
			if !ok || u.Unwrap() != raw {
				t.Fatalf("wrapped stream missing Unwrap() -> raw stream")
			}
			switch op {
			case "send":
				return s.Send(&message.Envelope{})
			case "recv":
				_, rErr := s.Recv()
				return rErr
			case "closesend":
				return s.CloseSend()
			case "close":
				return s.(interface{ Close() error }).Close()
			}
			return nil
		})(ctx, raw)
		if errors.CodeOf(err) != errors.CodeInternal {
			t.Fatalf("op %s: expected CodeInternal from recovered stream method panic, got %v", op, err)
		}
	}
}

func TestRecoveryDescriptorAppFilterProviderFactoryAndSchema(t *testing.T) {
	t.Parallel()

	desc := recovery.Descriptor()
	if desc.Ref.Kind != plugin.KindFilter || desc.Ref.Name != "recovery" {
		t.Fatalf("unexpected Descriptor Ref: %+v", desc.Ref)
	}
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema JSON: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	if _, ok := props["enabled"]; !ok {
		t.Fatalf("ConfigSchema missing property \"enabled\": %+v", schema)
	}

	if _, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{"enabled": "invalid"}), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for bad enabled bool, got %v", err)
	}

	cat := plugin.NewCatalog()
	if err := cat.Register(desc); err != nil {
		t.Fatal(err)
	}

	cfg := config.NewStore()
	cfg.RegisterSchema(config.FieldMeta{
		Path:       "interceptor.recovery.enabled",
		Type:       "boolean",
		Mutability: config.MutabilityDynamic,
	})
	srv := server.New()
	pr := peer.New(nil, nil)

	a := app.FromConfig(cfg,
		app.WithCatalog(cat),
		app.WithEnabledPlugins(desc.Ref),
		app.WithServers(srv),
		app.WithPeers(pr),
	)
	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	defer func() { _ = a.Shutdown(t.Context()) }()

	// Verify StageServer and StagePeerInbound attached at PriorityRecovery (not StagePeerOutbound).
	srvSpecs := srv.FilterChain().Specs()
	peerInSpecs := pr.InboundFilterChain().Specs()
	peerOutSpecs := pr.OutboundFilterChain().Specs()
	if len(srvSpecs) != 1 || srvSpecs[0].Priority != pipeline.PriorityRecovery {
		t.Fatalf("expected StageServer recovery filter at PriorityRecovery, got %+v", srvSpecs)
	}
	if len(peerInSpecs) != 1 || peerInSpecs[0].Priority != pipeline.PriorityRecovery {
		t.Fatalf("expected StagePeerInbound recovery filter at PriorityRecovery, got %+v", peerInSpecs)
	}
	if len(peerOutSpecs) != 0 {
		t.Fatalf("expected no StagePeerOutbound recovery filter, got %+v", peerOutSpecs)
	}

	// Panic on server handler converts to canonical CodeInternal.
	_, err := srv.FilterChain().WrapUnary(pipeline.CallInfo{Stage: pipeline.StageServer}, func(context.Context, *message.Envelope) (*message.Envelope, error) {
		panic("declarative-boom")
	})(t.Context(), &message.Envelope{Service: "svc", Method: "Op"})
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal from declarative recovery filter, got %v", err)
	}

	// FilterFactory instantiation & Reload toggle.
	inst, _ := a.Resolve(desc.Ref)
	ff := inst.(plugin.FilterFactory)
	rf, err := ff.NewFilter(t.Context(), config.NewMapDecoder(map[string]any{"enabled": true}))
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	_, err = rf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
		panic("factory-boom")
	})(t.Context(), &message.Envelope{})
	if errors.CodeOf(err) != errors.CodeInternal {
		t.Fatalf("expected CodeInternal from factory recovery filter, got %v", err)
	}
	if err := a.Reload(t.Context(), func(draft *config.Store) error {
		draft.SetOverride("interceptor.recovery.enabled", false)
		return nil
	}); err != nil {
		t.Fatalf("App.Reload: %v", err)
	}
	if len(srv.FilterChain().Specs()) != 0 {
		t.Fatalf("expected recovery filter disabled after Reload, got %+v", srv.FilterChain().Specs())
	}
}

