package server

import (
	"context"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

// DeferredDeliveryOptions bounds server-wide reservations, lifetime from
// reservation, and individual broker calls. All three limits must be positive.
type DeferredDeliveryOptions struct {
	MaxPending    int
	MaxWait       time.Duration
	SettleTimeout time.Duration
}

// WithDeferredDelivery enables explicit handoff on supported OneWay deliveries.
// Without a reservation the normal automatic settlement rules still apply.
func WithDeferredDelivery(opts DeferredDeliveryOptions) Option {
	return func(s *Server) { s.deferred = &opts }
}

type deliveryKey struct{}

// DeferDelivery reserves the same handoff as calling DeferSettlement on the
// envelope's DeferrableDelivery. Useful for generated and typed handlers.
func DeferDelivery(ctx context.Context) (message.DeferredDelivery, error) {
	if ctx == nil {
		return nil, errors.New(errors.CodeUnimplemented, "no deferrable OneWay delivery on this call")
	}
	scope, ok := ctx.Value(deliveryKey{}).(*deliveryScope)
	if !ok {
		return nil, errors.New(errors.CodeUnimplemented, "no deferrable OneWay delivery on this call")
	}
	return scope.DeferSettlement()
}

// The original delivery mutex linearizes reservation with manual settlement
// and the return of the outermost interceptor.
type deliveryScope struct {
	*trackedDelivery
	source  message.DeferredDeliverySource
	srv     *Server
	conn    context.Context
	closed  bool
	pending *deferredDelivery
}

func (s *deliveryScope) DeferSettlement() (message.DeferredDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.reserved || s.settled != unsettled {
		return nil, errors.New(errors.CodeFailedPrecondition, "delivery no longer available for handoff")
	}
	revoked, supported := s.source.DeferredSettlement()
	if !supported {
		return nil, errors.New(errors.CodeFailedPrecondition, "delivery has no active deferred settlement capability")
	}
	opts := s.srv.deferred
	for {
		n := s.srv.pendingDeliveries.Load()
		if n >= int64(opts.MaxPending) {
			return nil, errors.New(errors.CodeResourceExhausted, "too many pending deliveries").WithRetryable(true)
		}
		if s.srv.pendingDeliveries.CompareAndSwap(n, n+1) {
			break
		}
	}
	ctx, cancel := context.WithTimeout(s.conn, opts.MaxWait)
	s.pending = &deferredDelivery{scope: s, ctx: ctx, cancel: cancel, ready: make(chan struct{}), revoked: revoked}
	s.reserved = true
	return s.pending, nil
}

func (s *deliveryScope) finish(callErr error) *deferredDelivery {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	d := s.pending
	if d == nil {
		return nil
	}
	// Once the assignment or wait budget is lost, even a late handler
	// failure must not cause an automatic requeue or dead-letter.
	if d.lifetimeErr() != nil {
		d.cancel()
		return d
	}
	if callErr != nil {
		d.cancel()
		s.reserved = false
		s.srv.pendingDeliveries.Add(-1)
		return nil // original error drives normal settlement
	}
	close(d.ready)
	return d
}

type deferredDelivery struct {
	scope     *deliveryScope
	ctx       context.Context
	cancel    context.CancelFunc
	ready     chan struct{}
	revoked   <-chan struct{}
	attempted settlement // protected by scope.mu
}

func (d *deferredDelivery) Done() <-chan struct{} { return d.ctx.Done() }

func (d *deferredDelivery) lifetimeErr() error {
	select {
	case <-d.revoked:
		return errors.New(errors.CodeAborted, "delivery assignment revoked")
	default:
	}
	if err := d.scope.srv.baseCtx.Err(); err != nil {
		return errors.From(err)
	}
	if err := d.ctx.Err(); err != nil {
		return errors.From(err)
	}
	return nil
}

func (d *deferredDelivery) check() error {
	if err := d.lifetimeErr(); err != nil {
		return err
	}
	select {
	case <-d.ready:
		return nil
	default:
		return errors.New(errors.CodeFailedPrecondition, "delivery not activated")
	}
}

func (d *deferredDelivery) WaitReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
	case <-d.revoked:
	case <-d.ready:
	case <-d.ctx.Done():
	}
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}
	return d.check()
}

// wait reuses the admitted request's goroutine and both in-flight counters.
// Never settle on expiry: a timeout is not evidence that processing finished.
func (d *deferredDelivery) wait() {
	select {
	case <-d.revoked:
		d.cancel()
	case <-d.ctx.Done():
	}
	s := d.scope
	s.mu.Lock() // join a broker call before releasing the stream
	settled := s.settled != unsettled
	s.mu.Unlock()
	if !settled {
		s.srv.pendingDeliveries.Add(-1)
		s.srv.logger.Warn("argos: deferred delivery ended without confirmation", "code", errors.CodeOf(d.check()))
	}
}

func (d *deferredDelivery) apply(ctx context.Context, op settlement, run func(context.Context) error) error {
	s := d.scope
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled != unsettled {
		if s.settled == op && op != unsettled && s.reserved {
			return nil
		}
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	if err := d.check(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}
	// After an ambiguous publish/commit failure, do not switch terminal actions.
	prevAttempted := d.attempted
	if op != unsettled {
		if d.attempted != unsettled && d.attempted != op {
			return errors.New(errors.CodeFailedPrecondition, "conflicting settlement attempt")
		}
		d.attempted = op
	}
	attempt, cancel := context.WithTimeout(ctx, s.srv.deferred.SettleTimeout)
	defer cancel()
	stop := context.AfterFunc(d.ctx, cancel)
	defer stop()
	if err := run(attempt); err != nil {
		if op == deadLetter && prevAttempted == unsettled {
			if code := errors.CodeOf(err); code == errors.CodeUnimplemented || code == errors.CodeFailedPrecondition {
				d.attempted = prevAttempted
			}
		}
		return errors.From(err)
	}
	if op != unsettled {
		s.settled = op
		s.srv.pendingDeliveries.Add(-1)
		d.cancel()
	}
	return nil
}

func (d *deferredDelivery) Ack(ctx context.Context) error {
	return d.apply(ctx, ack, d.scope.inner.Ack)
}
func (d *deferredDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	return d.apply(ctx, nackKind(opts), func(c context.Context) error { return d.scope.inner.Nack(c, opts) })
}
func (d *deferredDelivery) Extend(ctx context.Context, seconds int64) error {
	return d.apply(ctx, unsettled, func(c context.Context) error { return d.scope.inner.Extend(c, seconds) })
}
func (d *deferredDelivery) DeadLetter(ctx context.Context, reason error) error {
	return d.apply(ctx, deadLetter, func(c context.Context) error { return d.scope.inner.DeadLetter(c, reason) })
}
