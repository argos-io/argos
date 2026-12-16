package ratelimit_test

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/plugin/governance/ratelimit"
)

func TestRateLimitPerKeyLRUAndIdleTTLProtectInFlight(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lim := ratelimit.New(ratelimit.Policy{
			Rate:          1,
			Burst:         1,
			MaxConcurrent: 1,
			MaxKeys:       2,
			IdleTTL:       5 * time.Second,
		})

		// Acquire busy-key and keep it in-flight.
		relBusy, _, ok := lim.AllowKey("busy")
		if !ok {
			t.Fatal("expected busy key allowed")
		}

		// Create 4 more keys; MaxKeys=2 should evict idle ones but NEVER evict "busy".
		for i := 0; i < 4; i++ {
			rel, _, ok := lim.AllowKey(fmt.Sprintf("k-%d", i))
			if !ok {
				t.Fatalf("k-%d expected allowed", i)
			}
			rel()
		}

		// "busy" still enforces MaxConcurrent=1 because it was never evicted.
		if _, _, ok := lim.AllowKey("busy"); ok {
			t.Fatal("in-flight busy key was evicted and bypassed MaxConcurrent")
		}
		snap := lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 2 {
			t.Fatalf("tracked_keys = %d, want 2", tracked)
		}

		// Advance past IdleTTL while "busy" is still in-flight: idle keys evicted, busy stays.
		time.Sleep(6 * time.Second)
		snap = lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 1 {
			t.Fatalf("expected only in-flight key after IdleTTL, got %d", tracked)
		}

		// Release "busy" and advance past IdleTTL again -> all keys evicted.
		relBusy()
		time.Sleep(6 * time.Second)
		snap = lim.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 0 {
			t.Fatalf("expected all idle keys evicted, got %d", tracked)
		}
	})
}
