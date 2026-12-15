package order_test

import (
	"errors"
	"testing"
	"time"

	"github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
)

func TestOrderAggregateInvariants(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_760_000_000, 0).UTC()
	if _, _, err := order.NewOrder("ord-1", "", "keyboard", now); !errors.Is(err, order.ErrInvalidOrder) {
		t.Fatalf("expected ErrInvalidOrder, got %v", err)
	}

	agg, ev, err := order.NewOrder("ord-1", "cust-42", "keyboard", now)
	if err != nil {
		t.Fatalf("NewOrder failed: %v", err)
	}
	if agg.Status != order.StatusCreated || ev.OrderID != "ord-1" {
		t.Fatalf("unexpected aggregate/event: %+v %+v", agg, ev)
	}

	cancelEv, err := agg.Cancel(now.Add(time.Minute))
	if err != nil || agg.Status != order.StatusCanceled || cancelEv.OrderID != "ord-1" {
		t.Fatalf("Cancel failed: err=%v agg=%+v ev=%+v", err, agg, cancelEv)
	}

	if _, err := agg.Cancel(now.Add(2 * time.Minute)); !errors.Is(err, order.ErrOrderAlreadyCanceled) {
		t.Fatalf("expected ErrOrderAlreadyCanceled on second cancel, got %v", err)
	}
}
