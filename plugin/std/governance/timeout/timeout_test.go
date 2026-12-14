package timeout_test

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/plugin/std/governance/timeout"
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
