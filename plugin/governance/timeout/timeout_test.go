package timeout_test

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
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

		// With a server cap: huge budgets clamp to maxTimeout; negative budgets are ignored.
		capped := timeout.ServerInterceptor(100*time.Millisecond, 150*time.Millisecond).WrapUnary(probe)
		if _, err := capped(t.Context(), withMeta("9223372036854775807")); err != nil || remaining != 150*time.Millisecond {
			t.Fatalf("expected huge budget clamped to 150ms, got remaining=%v err=%v", remaining, err)
		}
		if _, err := capped(t.Context(), withMeta("-5")); err != nil || remaining != 100*time.Millisecond {
			t.Fatalf("expected negative budget ignored (default 100ms), got remaining=%v err=%v", remaining, err)
		}
		if _, err := capped(t.Context(), withMeta("0")); errors.CodeOf(err) != errors.CodeDeadlineExceeded {
			t.Fatalf("expected zero budget to be expired, got %v", err)
		}
	})
}
