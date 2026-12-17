package app_test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/telemetry"
)

type autoTelemetryPlugin struct {
	telemetry.Provider
	log *eventLog
}

func (p *autoTelemetryPlugin) Start(context.Context) error {
	p.log.add("start:otel")
	return nil
}

func (p *autoTelemetryPlugin) Stop(context.Context) error {
	p.log.add("stop:otel")
	return nil
}

func (p *autoTelemetryPlugin) Flush(context.Context) error {
	p.log.add("flush:otel")
	return nil
}

func (p *autoTelemetryPlugin) Shutdown(context.Context) error {
	p.log.add("shutdown:otel")
	return nil
}

func TestAppHardeningJSONSchemaOfflineSensitiveAutoTelemetryAndMultiServerInspect(t *testing.T) {
	t.Parallel()

	// 1. Default App JSONSchema export never panics, and Reload before Start returns FailedPrecondition.
	cat := plugin.NewCatalog()
	secDesc := &plugin.Descriptor{
		Ref: plugin.Ref{Kind: plugin.KindSecurity, Name: "vault"},
		ConfigSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"entries": {
					"type": "array",
					"items": {
						"type": "object",
						"properties": {
							"credential_blob": {"type": "string", "x-sensitive": true}
						}
					}
				}
			},
			"oneOf": [
				{"properties": {"root_pin": {"type": "string", "writeOnly": true}}}
			]
		}`),
		New: func(context.Context, config.Decoder, plugin.Resolver) (plugin.Instance, error) {
			return struct{}{}, nil
		},
	}
	if err := cat.Register(secDesc); err != nil {
		t.Fatal(err)
	}

	cfg := config.NewStore()
	cfg.SetOverride("security.vault.root_pin", "pin-999")
	cfg.SetOverride("security.vault.entries", []any{
		map[string]any{"credential_blob": "top-secret-blob", "id": "e1"},
	})

	srv1 := server.New()
	_ = server.RegisterTypedUnary(srv1, &contract.Operation{Service: "svc.One", Name: "Alpha"}, func(_ context.Context, r *struct{}) (*struct{}, error) {
		return r, nil
	})
	srv2 := server.New()
	_ = server.RegisterTypedUnary(srv2, &contract.Operation{Service: "svc.Two", Name: "Beta"}, func(_ context.Context, r *struct{}) (*struct{}, error) {
		return r, nil
	})

	log := &eventLog{}
	otelInst := &autoTelemetryPlugin{Provider: telemetry.NoopProvider(nil), log: log}
	otelRef := plugin.Ref{Kind: plugin.KindTelemetry, Name: "otel"}
	bizRef := plugin.Ref{Kind: plugin.KindTransport, Name: "biz"}

	a := app.New(
		app.WithConfig(cfg),
		app.WithCatalog(cat),
		app.WithServers(nil, srv1, nil, srv2),
		app.WithPluginInstance(otelRef, otelInst),
		app.WithPluginInstance(bizRef, &scriptedPlugin{name: "biz", log: log}, otelRef),
		app.WithEnabledPlugins(secDesc.Ref),
	)

	if _, err := a.Config().JSONSchema(); err != nil {
		t.Fatalf("App.Config().JSONSchema() failed: %v", err)
	}

	// Offline Explain BEFORE Start must already redact ConfigSchema items + oneOf secrets.
	for _, e := range a.Config().Explain() {
		switch e.Path {
		case "security.vault.root_pin":
			if !e.Sensitive || e.Value != "***REDACTED***" {
				t.Fatalf("offline oneOf secret leaked before Start: %+v", e)
			}
		case "security.vault.entries":
			arr := e.Value.([]any)
			m := arr[0].(map[string]any)
			if m["credential_blob"] != "***REDACTED***" || m["id"] != "e1" {
				t.Fatalf("offline items secret leaked before Start: %+v", m)
			}
		}
	}

	// Reload before Start must return FailedPrecondition.
	if err := a.Reload(t.Context(), nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on Reload before Start, got %v", err)
	}

	if err := a.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	manifest := a.Inspect()
	if manifest.Contracts == nil || len(manifest.Contracts.Services) != 2 {
		t.Fatalf("expected merged contracts from both servers, got %+v", manifest.Contracts)
	}

	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Auto-bound KindTelemetry Provider must NOT be stopped early in Step 5; it flushes and shuts down once at Steps 6-7.
	want := []string{"start:otel", "start:biz", "stop:biz", "flush:otel", "shutdown:otel"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("auto-bound telemetry lifecycle order:\n got:  %v\n want: %v", got, want)
	}
}
