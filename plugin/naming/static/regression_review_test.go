package static_test

import (
	"context"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/plugin/naming/static"
)

type updateOnErr struct {
	context.Context
	once sync.Once
	cb   func()
}

func (b *updateOnErr) Err() error { b.once.Do(b.cb); return b.Context.Err() }

func TestWatchInitialSnapshotIsAtomic(t *testing.T) {
	t.Parallel()
	r := static.NewRegistry(map[string][]naming.Endpoint{"target": {{Address: "old"}}})
	c := &updateOnErr{Context: t.Context(), cb: func() { r.Set("target", []naming.Endpoint{{Address: "new"}}) }}
	ch, err := r.Watch(c, "target")
	if err != nil {
		t.Fatal(err)
	}
	seed := <-ch
	eps, _ := r.Resolve(t.Context(), "target")
	if seed.Endpoints[0].Address != eps[0].Address {
		t.Fatalf("seed=%s resolve=%s queued updates=%d", seed.Endpoints[0].Address, eps[0].Address, len(ch))
	}
}
