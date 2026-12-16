package ratelimit_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/plugin/governance/ratelimit"
)

type managedFilter interface {
	pipeline.Interceptor
	plugin.Reloader
	plugin.Inspector
	plugin.Stopper
}

func TestRateLimitFilterReloadsInPlaceSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		inst, err := ratelimit.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{
			"max_concurrent": 7,
		}), nil)
		if err != nil {
			t.Fatalf("Descriptor.New: %v", err)
		}
		ic, err := inst.(plugin.FilterFactory).NewFilter(t.Context(), config.NewMapDecoder(map[string]any{
			"rate":  "1",
			"burst": 1,
		}))
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		mf, ok := ic.(managedFilter)
		if !ok {
			t.Fatalf("filter %T must implement Interceptor+Reloader+Inspector+Stopper", ic)
		}
		h := mf.WrapUnary(func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return &message.Envelope{}, nil
		})
		if _, err := h(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("first call: %v", err)
		}
		if _, err := h(t.Context(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected exhaustion, got %v", err)
		}

		for range 3 {
			if err := mf.Reload(t.Context(), config.NewMapDecoder(map[string]any{
				"rate":  json.Number("1000"),
				"burst": int64(5),
			})); err != nil {
				t.Fatalf("Reload: %v", err)
			}
		}
		snap, isSingle := inst.(plugin.Inspector).Inspect().(map[string]any)
		if !isSingle {
			t.Fatalf("reload must not grow plugin instances: %+v", inst.(plugin.Inspector).Inspect())
		}
		if snap["burst"] != 5 || snap["rate"] != 1000.0 || snap["max_concurrent"] != 7 {
			t.Fatalf("unexpected reloaded snapshot (plugin defaults must be kept): %+v", snap)
		}
		time.Sleep(10 * time.Millisecond)
		if _, err := h(t.Context(), &message.Envelope{}); err != nil {
			t.Fatalf("existing handler must see reloaded policy: %v", err)
		}

		for _, bad := range []map[string]any{
			{"rate": "fast"},
			{"rate": -1},
			{"burst": 1.5},
			{"max_concurrent": []string{"x"}},
		} {
			if err := mf.Reload(t.Context(), config.NewMapDecoder(bad)); errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected InvalidArgument for %v, got %v", bad, err)
			}
		}
		if got := mf.Inspect().(map[string]any)["burst"]; got != 5 {
			t.Fatalf("rejected reload must leave policy untouched, burst=%v", got)
		}

		if err := mf.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if got, _ := inst.(plugin.Inspector).Inspect().([]any); len(got) != 0 {
			t.Fatalf("stopped filter must be removed, got %+v", got)
		}
	})
}

func TestRateLimitConfigErrors(t *testing.T) {
	t.Parallel()

	if _, err := ratelimit.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{"burst": "x"}), nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected Descriptor.New InvalidArgument, got %v", err)
	}
	lim := ratelimit.New(ratelimit.Policy{Rate: 1})
	if err := lim.Reload(t.Context(), config.NewMapDecoder(map[string]any{"rate": "nan"})); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected Limiter.Reload InvalidArgument, got %v", err)
	}
	for _, v := range []any{2, int64(2), 2.5, json.Number("2.5"), "2.5"} {
		if err := lim.Reload(t.Context(), config.NewMapDecoder(map[string]any{"rate": v})); err != nil {
			t.Fatalf("rate %T(%v) rejected: %v", v, v, err)
		}
	}
}

func TestRateLimitTinyRateRetryAfterNoOverflowSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lim := ratelimit.New(ratelimit.Policy{Rate: 1e-300, Burst: 1})
		if _, _, ok := lim.Allow(); !ok {
			t.Fatal("expected first call allowed")
		}
		_, wait, ok := lim.Allow()
		if ok || wait <= 0 || wait > time.Hour {
			t.Fatalf("expected bounded positive RetryAfter, got ok=%v wait=%v", ok, wait)
		}
	})
}
