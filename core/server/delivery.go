package server

import (
	"context"
	"sync"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

type settlement uint8

const (
	unsettled settlement = iota
	ack
	nack
	requeue
	deadLetter
)

type trackedDelivery struct {
	inner    message.Delivery
	mu       sync.Mutex
	settled  settlement
	reserved bool
}

func wrapTrackedDelivery(d message.Delivery) *trackedDelivery {
	if d == nil {
		return nil
	}
	if td, ok := d.(*trackedDelivery); ok {
		return td
	}
	return &trackedDelivery{inner: d}
}

func (t *trackedDelivery) isSettled() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.settled != unsettled
}

// Serialize manual and automatic decisions, including the broker operation.
// A failed attempt is not a successful settlement.
func (t *trackedDelivery) apply(op settlement, run func() error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.reserved {
		return errors.New(errors.CodeFailedPrecondition, "settlement reserved for worker")
	}
	if t.settled != unsettled {
		if t.settled == op && op != unsettled {
			return nil
		}
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	if err := run(); err != nil {
		return err
	}
	t.settled = op
	return nil
}

func (t *trackedDelivery) Ack(ctx context.Context) error {
	return t.apply(ack, func() error { return t.inner.Ack(ctx) })
}

func nackKind(opts message.NackOptions) settlement {
	if opts.Requeue {
		return requeue
	}
	return nack
}

func (t *trackedDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	return t.apply(nackKind(opts), func() error { return t.inner.Nack(ctx, opts) })
}

func (t *trackedDelivery) Extend(ctx context.Context, seconds int64) error {
	return t.apply(unsettled, func() error { return t.inner.Extend(ctx, seconds) })
}

func (t *trackedDelivery) DeadLetter(ctx context.Context, reason error) error {
	return t.apply(deadLetter, func() error { return t.inner.DeadLetter(ctx, reason) })
}

func (s *Server) autoSettleDelivery(ctx context.Context, td *trackedDelivery, callErr error) {
	if td == nil || td.isSettled() {
		return
	}
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var err error
	switch {
	case callErr == nil:
		backoffs := [3]time.Duration{20 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond}
		for attempt := 0; ; attempt++ {
			err = td.Ack(settleCtx)
			if err == nil || !errors.IsRetryable(err) || attempt >= len(backoffs) {
				break
			}
			timer := time.NewTimer(backoffs[attempt])
			select {
			case <-timer.C:
			case <-settleCtx.Done():
				timer.Stop()
				attempt = len(backoffs)
			}
		}
	case errors.IsRetryable(callErr):
		err = td.Nack(settleCtx, message.NackOptions{Requeue: true, Reason: callErr})
	default:
		err = td.DeadLetter(settleCtx, callErr)
		if code := errors.CodeOf(err); code == errors.CodeUnimplemented || code == errors.CodeFailedPrecondition {
			err = td.Nack(settleCtx, message.NackOptions{Reason: callErr})
		}
	}
	if err != nil {
		s.logger.Error("argos: delivery remains unsettled", "code", errors.CodeOf(err))
	}
}

func (s *Server) releaseDeliveryOnDrain(ctx context.Context, td *trackedDelivery) bool {
	if td == nil || td.isSettled() {
		return true
	}
	dr, ok := td.inner.(message.DrainReleaser)
	if !ok {
		return false
	}
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := td.apply(requeue, func() error { return dr.ReleaseOnDrain(settleCtx) })
	if err != nil {
		s.logger.Error("argos: failed releasing delivery on drain", "code", errors.CodeOf(err))
		return false
	}
	return true
}
