package message

import "context"

// DeferredDeliverySource is an optional transport-side capability. Supported
// deliveries remain usable until the server's PacketStream callback returns.
// Closing revoked invalidates this assignment; nil means no revocation signal.
type DeferredDeliverySource interface {
	Delivery
	DeferredSettlement() (revoked <-chan struct{}, supported bool)
}

// DeferrableDelivery reserves a transfer during an inbound OneWay call.
// Reservation alone does not authorize a worker to start processing.
type DeferrableDelivery interface {
	Delivery
	DeferSettlement() (DeferredDelivery, error)
}

// DeferredDelivery is a bounded, single-owner handoff. A worker must call
// WaitReady with its own context before performing side effects. It must not
// wait inline in the handler: activation requires the entire chain to return.
// Done signals settlement, revocation, cancellation or expiry, not success.
type DeferredDelivery interface {
	Delivery
	WaitReady(context.Context) error
	Done() <-chan struct{}
}
