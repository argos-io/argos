package server

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

type unavailableDLQ struct {
	message.Delivery
	t *testing.T
}

func (d unavailableDLQ) DeadLetter(context.Context, error) error {
	return errors.New(errors.CodeUnavailable, "temporary DLQ outage").WithRetryable(true)
}

func (d unavailableDLQ) Nack(_ context.Context, opts message.NackOptions) error {
	d.t.Errorf("temporary DLQ failure: Nack requeue=%t", opts.Requeue)
	return nil
}

func TestDLQOutagePreservesDelivery(t *testing.T) {
	t.Parallel()
	New().autoSettleDelivery(t.Context(), wrapTrackedDelivery(unavailableDLQ{t: t}), errors.New(errors.CodeInvalidArgument, "invalid"))
}
