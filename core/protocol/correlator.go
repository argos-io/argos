package protocol

import (
	"context"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

type pendingResult struct {
	pkt *transport.Packet
	err error
}

// Pending represents an in-flight correlated request awaiting a response Packet.
type Pending[ID comparable] struct {
	id         ID
	ch         chan pendingResult
	cancelFunc func()
}

// Wait blocks until the response arrives, ctx expires/cancels, or the correlator closes.
// Canceling ctx removes the pending entry to prevent memory leaks.
func (p *Pending[ID]) Wait(ctx context.Context) (*transport.Packet, error) {
	if p == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "pending correlator handle is nil").WithDomain(errors.DomainProtocol)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case res := <-p.ch:
		return res.pkt, res.err
	case <-ctx.Done():
		p.Cancel()
		// Drain if a response (success or error) raced concurrently right as ctx canceled.
		select {
		case res := <-p.ch:
			return res.pkt, res.err
		default:
		}
		return nil, errors.From(ctx.Err())
	}
}

// Cancel removes the pending entry from the Correlator if it has not yet resolved.
func (p *Pending[ID]) Cancel() {
	if p != nil && p.cancelFunc != nil {
		p.cancelFunc()
	}
}

// Correlator matches out-of-order responses to concurrent requests by correlation ID
// across either a single multiplexed connection or split request/reply channels.
type Correlator[ID comparable] struct {
	mu      sync.Mutex
	closed  bool
	closeEr error
	pending map[ID]chan pendingResult
}

// NewCorrelator creates a new concurrent ID-based Correlator.
func NewCorrelator[ID comparable]() *Correlator[ID] {
	return &Correlator[ID]{
		pending: make(map[ID]chan pendingResult),
	}
}

// Register registers id and returns a Pending handle to await the response.
func (c *Correlator[ID]) Register(id ID) (*Pending[ID], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		if c.closeEr != nil {
			return nil, c.closeEr
		}
		return nil, errors.New(errors.CodeUnavailable, "correlator closed").WithDomain(errors.DomainProtocol)
	}
	if _, exists := c.pending[id]; exists {
		return nil, errors.Newf(errors.CodeAlreadyExists, "duplicate correlation id %v", id).
			WithDomain(errors.DomainProtocol)
	}
	ch := make(chan pendingResult, 1)
	c.pending[id] = ch
	return &Pending[ID]{
		id: id,
		ch: ch,
		cancelFunc: func() {
			c.mu.Lock()
			if cur, ok := c.pending[id]; ok && cur == ch {
				delete(c.pending, id)
			}
			c.mu.Unlock()
		},
	}, nil
}

// Resolve delivers pkt to the waiter registered under id. Returns false if not found.
func (c *Correlator[ID]) Resolve(id ID, pkt *transport.Packet) bool {
	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if !ok {
		return false
	}
	ch <- pendingResult{pkt: pkt}
	return true
}

// Reject delivers err to the waiter registered under id. Returns false if not found.
func (c *Correlator[ID]) Reject(id ID, err error) bool {
	if err == nil {
		err = errors.New(errors.CodeInternal, "correlator rejected with nil error")
	}
	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if !ok {
		return false
	}
	ch <- pendingResult{err: err}
	return true
}

// Close closes the Correlator and rejects all currently pending waiters with err.
func (c *Correlator[ID]) Close(err error) {
	if err == nil {
		err = errors.New(errors.CodeUnavailable, "correlator closed").WithDomain(errors.DomainProtocol)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.closeEr = err
	waiters := c.pending
	c.pending = make(map[ID]chan pendingResult)
	c.mu.Unlock()

	for _, ch := range waiters {
		ch <- pendingResult{err: err}
	}
}

// Len returns the number of currently pending entries.
func (c *Correlator[ID]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// FIFOPending represents a single ordered waiter on a FIFOCorrelator.
type FIFOPending struct {
	ch    chan pendingResult
	abort func()
}

// Abort removes an unsent waiter slot from the FIFO queue when sending the
// corresponding request failed before reaching the wire. Do NOT call Abort after
// bytes have been written to the peer, because the peer will still emit an ordered reply.
func (f *FIFOPending) Abort() {
	if f != nil && f.abort != nil {
		f.abort()
	}
}

// Wait awaits the next ordered response or ctx cancellation.
func (f *FIFOPending) Wait(ctx context.Context) (*transport.Packet, error) {
	if f == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "fifo pending correlator handle is nil").WithDomain(errors.DomainProtocol)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case res := <-f.ch:
		return res.pkt, res.err
	case <-ctx.Done():
		select {
		case res := <-f.ch:
			return res.pkt, res.err
		default:
		}
		return nil, errors.From(ctx.Err())
	}
}

// FIFOCorrelator pairs requests and responses strictly in FIFO send order (for HTTP/1.1, RESP, etc.).
type FIFOCorrelator struct {
	mu      sync.Mutex
	closed  bool
	closeEr error
	queue   []chan pendingResult
	head    int
}

// NewFIFOCorrelator creates a new FIFO ordered correlator.
func NewFIFOCorrelator() *FIFOCorrelator {
	return &FIFOCorrelator{}
}

func (f *FIFOCorrelator) compactLocked() {
	n := len(f.queue) - f.head
	if n == 0 {
		f.head = 0
		if cap(f.queue) > 64 {
			f.queue = nil
		} else {
			f.queue = f.queue[:0]
		}
		return
	}
	if f.head >= 64 && f.head*2 >= len(f.queue) {
		copy(f.queue, f.queue[f.head:])
		clear(f.queue[n:])
		f.queue = f.queue[:n]
		f.head = 0
	}
}

func (f *FIFOCorrelator) popLocked() (chan pendingResult, bool) {
	if f.head >= len(f.queue) {
		return nil, false
	}
	ch := f.queue[f.head]
	f.queue[f.head] = nil
	f.head++
	f.compactLocked()
	return ch, true
}

// Enqueue registers a waiter at the back of the FIFO queue.
func (f *FIFOCorrelator) Enqueue() (*FIFOPending, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		if f.closeEr != nil {
			return nil, f.closeEr
		}
		return nil, errors.New(errors.CodeUnavailable, "fifo correlator closed").WithDomain(errors.DomainProtocol)
	}
	ch := make(chan pendingResult, 1)
	f.queue = append(f.queue, ch)
	// A cancelled post-send waiter deliberately keeps its queue slot: the peer
	// still answers in order, and the buffered channel absorbs that reply so it
	// is never misdelivered to the next waiter. Callers whose write fails before
	// reaching the wire may call Abort() to discard the unsent slot.
	return &FIFOPending{
		ch: ch,
		abort: func() {
			f.mu.Lock()
			for i := f.head; i < len(f.queue); i++ {
				if f.queue[i] == ch {
					copy(f.queue[i:], f.queue[i+1:])
					f.queue[len(f.queue)-1] = nil
					f.queue = f.queue[:len(f.queue)-1]
					f.compactLocked()
					break
				}
			}
			f.mu.Unlock()
		},
	}, nil
}

// ResolveNext delivers pkt to the oldest queued waiter.
func (f *FIFOCorrelator) ResolveNext(pkt *transport.Packet) bool {
	f.mu.Lock()
	ch, ok := f.popLocked()
	f.mu.Unlock()
	if !ok {
		return false
	}
	ch <- pendingResult{pkt: pkt}
	return true
}

// RejectNext delivers err to the oldest queued waiter.
func (f *FIFOCorrelator) RejectNext(err error) bool {
	if err == nil {
		err = errors.New(errors.CodeInternal, "fifo correlator rejected with nil error")
	}
	f.mu.Lock()
	ch, ok := f.popLocked()
	f.mu.Unlock()
	if !ok {
		return false
	}
	ch <- pendingResult{err: err}
	return true
}

// Close closes the FIFO correlator and rejects all queued waiters.
func (f *FIFOCorrelator) Close(err error) {
	if err == nil {
		err = errors.New(errors.CodeUnavailable, "fifo correlator closed").WithDomain(errors.DomainProtocol)
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	f.closeEr = err
	q := f.queue
	f.queue = nil
	f.mu.Unlock()
	for _, ch := range q {
		ch <- pendingResult{err: err}
	}
}

// Len returns the number of queued waiters.
func (f *FIFOCorrelator) Len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queue)
}
