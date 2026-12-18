package app_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
)

type drainPlugin struct {
	scriptedPlugin
	drain func(context.Context) error
}

func (p *drainPlugin) Drain(ctx context.Context) error {
	p.log.add("drain:" + p.name)
	if p.drain != nil {
		return p.drain(ctx)
	}
	return nil
}

type drainTransport struct {
	transport.ClientTransport
	log *eventLog
}

func (d *drainTransport) Close(context.Context) error { d.log.add("client:close"); return nil }

func TestGracefulDrainers(t *testing.T) {
	t.Parallel()
	for _, test := range []string{"success", "error", "timeout", "rollback"} {
		t.Run(test, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				log := &eventLog{}
				aRef, bRef := plugin.Ref{Kind: "biz", Name: "source"}, plugin.Ref{Kind: "biz", Name: "sink"}
				source := &drainPlugin{scriptedPlugin: scriptedPlugin{name: "source", log: log}}
				sink := &drainPlugin{scriptedPlugin: scriptedPlugin{name: "sink", log: log}}
				wantCode := errors.CodeOK
				switch test {
				case "error":
					wantCode = errors.CodeAborted
					source.drain = func(context.Context) error { return errors.New(errors.CodeAborted, "failed") }
				case "timeout":
					wantCode = errors.CodeDeadlineExceeded
					source.drain = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
				case "rollback":
					source.readyErr = errors.New(errors.CodeUnavailable, "not ready")
				}
				a := app.New(app.WithPluginInstance(aRef, source, bRef), app.WithPluginInstance(bRef, sink),
					app.WithManagedClient("backend", client.New(client.WithTransport(&drainTransport{log: log}))),
					app.WithDrainTimings(0, time.Second))
				if err := a.Start(t.Context()); (err != nil) != (test == "rollback") {
					t.Fatalf("Start: %v", err)
				}
				if err := a.Shutdown(t.Context()); errors.CodeOf(err) != wantCode {
					t.Fatalf("Shutdown: %v", err)
				}
				if err := a.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := []string{"start:sink", "start:source"}
				if test != "rollback" {
					want = append(want, "drain:source")
					if test != "timeout" {
						want = append(want, "drain:sink")
					}
				}
				want = append(want, "client:close", "stop:source", "stop:sink")
				if got := log.snapshot(); !slices.Equal(got, want) {
					t.Fatalf("got %v, want %v", got, want)
				}
			})
		})
	}
}
