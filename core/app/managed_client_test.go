package app_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/naming"
)

type managedRegistry struct {
	naming.Registry
	ch  chan naming.Event
	ctx context.Context
}

func (r *managedRegistry) Watch(ctx context.Context, _ string) (<-chan naming.Event, error) {
	r.ctx = ctx
	return r.ch, nil
}

func TestManagedClientClosesWatch(t *testing.T) {
	t.Parallel()
	reg := &managedRegistry{ch: make(chan naming.Event, 1)}
	reg.ch <- naming.Event{Endpoints: []naming.Endpoint{{Address: "s"}}}
	sel := &naming.Selector{Registry: reg}
	defer sel.Close()
	a := app.New(app.WithManagedClient("backend", client.New(client.WithSelector(sel))))
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sel.Select(t.Context(), "s", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reg.ctx.Err() == nil {
		t.Fatal("watch not canceled")
	}
}
