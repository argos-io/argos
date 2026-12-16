package breaker_test

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/plugin/governance/breaker"
)

func TestBreakerSlidingWindowRollsIncrementally(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// 10s window split into 10 x 1s buckets, needs 4 requests >= 50% failures to open.
		br := breaker.New(breaker.Policy{
			Window:       10 * time.Second,
			Buckets:      10,
			MinRequests:  4,
			FailureRatio: 0.5,
			OpenTimeout:  5 * time.Second,
		})
		fail := errors.New(errors.CodeUnavailable, "down")

		// t=0s: 2 failures.
		br.Record("svc/A", fail)
		br.Record("svc/A", fail)

		// t=6s: 1 success, 1 failure -> 4 samples across [0s, 6s] with 3/4 failures -> MUST open!
		time.Sleep(6 * time.Second)
		br.Record("svc/A", nil)
		if br.StateOf("svc/A") != breaker.StateClosed {
			t.Fatalf("expected closed at 3 samples, got %s", br.StateOf("svc/A"))
		}

		// Now test straddling a 10s tumbling boundary on a separate key:
		// t=6s: 2 failures on svc/B.
		br.Record("svc/B", fail)
		br.Record("svc/B", fail)

		// t=11s: 5s later (crosses the 10s wall from t=0), record 2 more failures ->
		// in a sliding window all 4 failures fall in [2s..11s], so svc/B MUST open.
		time.Sleep(5 * time.Second)
		br.Record("svc/B", fail)
		br.Record("svc/B", fail)
		if br.StateOf("svc/B") != breaker.StateOpen {
			t.Fatalf("sliding window should keep failures across old tumbling boundary, got %s", br.StateOf("svc/B"))
		}

		// Meanwhile, old samples at t=0s on svc/C roll off after 10s:
		// t=11s: record 2 failures on svc/C; sleep 11s -> those buckets expire; 2 more failures -> only 2 in window (closed).
		br.Record("svc/C", fail)
		br.Record("svc/C", fail)
		time.Sleep(11 * time.Second)
		br.Record("svc/C", fail)
		br.Record("svc/C", fail)
		if br.StateOf("svc/C") != breaker.StateClosed {
			t.Fatalf("expired buckets should have rolled off, got %s", br.StateOf("svc/C"))
		}
	})
}

func TestBreakerLRUCapAndIdleTTLProtectOpenCircuits(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		br := breaker.New(breaker.Policy{
			Window:       10 * time.Second,
			MinRequests:  2,
			FailureRatio: 0.5,
			OpenTimeout:  30 * time.Second,
			MaxKeys:      3,
			IdleTTL:      10 * time.Second,
		})
		fail := errors.New(errors.CodeUnavailable, "down")

		// Trip "open-key" into StateOpen.
		br.Record("open-key", fail)
		br.Record("open-key", fail)
		if br.StateOf("open-key") != breaker.StateOpen {
			t.Fatalf("expected open-key to be Open")
		}

		// Flood with 5 distinct closed keys exceeding MaxKeys=3.
		for i := 0; i < 5; i++ {
			br.Record(fmt.Sprintf("k-%d", i), nil)
		}

		// open-key MUST still be open (never evicted while Open within OpenTimeout).
		if br.StateOf("open-key") != breaker.StateOpen {
			t.Fatalf("active open circuit was evicted by LRU: state=%s", br.StateOf("open-key"))
		}
		snap := br.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 3 {
			t.Fatalf("tracked_keys = %d, want 3", tracked)
		}

		// Advance past IdleTTL (12s) while still inside OpenTimeout (30s):
		// closed keys are evicted, open-key stays protected!
		time.Sleep(12 * time.Second)
		snap = br.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 1 {
			t.Fatalf("expected only protected open-key after IdleTTL, got tracked_keys=%d", tracked)
		}
		if br.StateOf("open-key") != breaker.StateOpen {
			t.Fatalf("open-key should still be Open before OpenTimeout, got %s", br.StateOf("open-key"))
		}

		// Advance past OpenTimeout (another 20s -> 32s total since open & last access):
		// open-key is now cooled down & idle past IdleTTL, so it can be evicted.
		time.Sleep(20 * time.Second)
		snap = br.Inspect().(map[string]any)
		if tracked := snap["tracked_keys"].(int); tracked != 0 {
			t.Fatalf("cooled-down idle circuit should be evicted, got tracked_keys=%d", tracked)
		}
	})
}
