package argostest

import (
	"context"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// DeadLetterRecord stores a packet routed to the dead-letter queue along with its reason.
type DeadLetterRecord struct {
	Topic  string
	Packet *transport.Packet
	Reason error
}

// MemBusBroker is an isolated in-memory PacketStream pub/sub broker implementing
// transport.ServerTransport and transport.ClientTransport with Delivery Ack/Nack/Extend/DLQ.
type MemBusBroker struct {
	mu        sync.RWMutex
	closed    bool
	doneCh    chan struct{}
	subNotify chan struct{}
	subs      map[string][]*memBusSub
	dlq       []DeadLetterRecord

	rrMu    sync.Mutex
	groupRR map[string]uint64

	acked   atomic.Int64
	nacked  atomic.Int64
	extends atomic.Int64
}

type memBusSub struct {
	topic     string
	group     string
	ch        chan *transport.Packet
	doneCh    chan struct{}
	closeOnce sync.Once
}

func (s *memBusSub) close() {
	s.closeOnce.Do(func() {
		close(s.doneCh)
	})
}

// NewMemBusBroker creates an isolated in-memory message broker.
func NewMemBusBroker() *MemBusBroker {
	return &MemBusBroker{
		doneCh:    make(chan struct{}),
		subNotify: make(chan struct{}),
		subs:      make(map[string][]*memBusSub),
		groupRR:   make(map[string]uint64),
	}
}

func (b *MemBusBroker) Addr() string          { return "membus://local" }
func (b *MemBusBroker) IsSingleSession() bool { return false }

func (b *MemBusBroker) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "MemBusBroker is a native PacketStream transport")
}

// ServePackets binds a Server PacketStream consumer stream to the broker.
// Subscriptions are created via Subscribe or default topic "*" / ServePackets head path.
func (b *MemBusBroker) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	ps := b.Subscribe(ctx, "*", "default")
	defer ps.Close()
	onPacketStream(ctx, ps)
	select {
	case <-b.doneCh:
	case <-ctx.Done():
	}
	return nil
}

// WaitSubscriber blocks until at least one subscriber exists for topic (or "*"), or ctx cancels.
func (b *MemBusBroker) WaitSubscriber(ctx context.Context, topic string) error {
	if topic == "" {
		topic = "*"
	}
	for {
		b.mu.RLock()
		hasSub := len(b.subs[topic]) > 0 || (topic != "*" && len(b.subs["*"]) > 0)
		ch := b.subNotify
		b.mu.RUnlock()
		if hasSub {
			return nil
		}
		select {
		case <-ch:
		case <-b.doneCh:
			return errors.New(errors.CodeUnavailable, "membus broker closed")
		case <-ctx.Done():
			return errors.From(ctx.Err())
		}
	}
}

// Subscribe creates a PacketStream reading messages published to topic (or "*" for all topics).
func (b *MemBusBroker) Subscribe(ctx context.Context, topic, group string) transport.PacketStream {
	if topic == "" {
		topic = "*"
	}
	sub := &memBusSub{
		topic:  topic,
		group:  group,
		ch:     make(chan *transport.Packet, 64),
		doneCh: make(chan struct{}),
	}
	b.mu.Lock()
	b.subs[topic] = append(b.subs[topic], sub)
	close(b.subNotify)
	b.subNotify = make(chan struct{})
	b.mu.Unlock()

	return &memBusStream{
		ctx:    ctx,
		broker: b,
		sub:    sub,
		head: transport.StreamHead{
			Scheme: "membus",
			Path:   topic,
		},
	}
}

func (b *MemBusBroker) unsubscribe(sub *memBusSub) {
	if sub == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	list := b.subs[sub.topic]
	for i, candidate := range list {
		if candidate == sub {
			b.subs[sub.topic] = slices.Delete(list, i, i+1)
			if len(b.subs[sub.topic]) == 0 {
				delete(b.subs, sub.topic)
			}
			break
		}
	}
}

func (b *MemBusBroker) nextGroupIndex(groupKey string) uint64 {
	b.rrMu.Lock()
	idx := b.groupRR[groupKey]
	b.groupRR[groupKey] = idx + 1
	b.rrMu.Unlock()
	return idx
}

// Publish publishes pkt onto topic and delivers a copy with an independent Delivery handle
// to matching subscribers, round-robining within each consumer group.
func (b *MemBusBroker) Publish(ctx context.Context, topic string, pkt *transport.Packet) error {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return errors.New(errors.CodeUnavailable, "membus broker closed")
	}
	var snapshot []*memBusSub
	snapshot = append(snapshot, b.subs[topic]...)
	if topic != "*" {
		snapshot = append(snapshot, b.subs["*"]...)
	}
	b.mu.RUnlock()

	var selected []*memBusSub
	var groupOrder []string
	groups := make(map[string][]*memBusSub)
	for _, sub := range snapshot {
		if sub.group == "" {
			selected = append(selected, sub)
			continue
		}
		groupKey := sub.topic + "|" + sub.group
		if _, exists := groups[groupKey]; !exists {
			groupOrder = append(groupOrder, groupKey)
		}
		groups[groupKey] = append(groups[groupKey], sub)
	}
	for _, groupKey := range groupOrder {
		members := groups[groupKey]
		idx := b.nextGroupIndex(groupKey) % uint64(len(members))
		selected = append(selected, members[idx])
	}

	for _, sub := range selected {
		select {
		case <-sub.doneCh:
			continue
		default:
		}
		cloned := clonePacket(pkt)
		if cloned.Attrs == nil {
			cloned.Attrs = make(map[string]string)
		}
		cloned.Attrs["mq.topic"] = topic
		cloned.Delivery = &memDelivery{
			broker: b,
			topic:  topic,
			pkt:    cloned,
		}
		select {
		case sub.ch <- cloned:
		case <-sub.doneCh:
			continue
		case <-ctx.Done():
			return errors.From(ctx.Err())
		case <-b.doneCh:
			return errors.New(errors.CodeUnavailable, "membus broker closed")
		}
	}
	return nil
}

func (b *MemBusBroker) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "MemBusBroker is a native PacketStream transport")
}

// OpenPacketStream opens a PacketStream publishing to target/head.Path (and optionally receiving replies).
func (b *MemBusBroker) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}
	topic := head.Path
	if topic == "" {
		topic = target.Address
	}
	replyTopic := topic + ".reply"
	sub := &memBusSub{
		topic:  replyTopic,
		group:  "",
		ch:     make(chan *transport.Packet, 16),
		doneCh: make(chan struct{}),
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, errors.New(errors.CodeUnavailable, "membus broker closed")
	}
	b.subs[replyTopic] = append(b.subs[replyTopic], sub)
	close(b.subNotify)
	b.subNotify = make(chan struct{})
	b.mu.Unlock()

	return &memBusStream{
		ctx:    ctx,
		broker: b,
		topic:  topic,
		sub:    sub,
		head:   head.Clone(),
	}, nil
}

func (b *MemBusBroker) Close(context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.doneCh)
		for _, list := range b.subs {
			for _, sub := range list {
				sub.close()
			}
		}
	}
	b.mu.Unlock()
	return nil
}

func (b *MemBusBroker) AckedCount() int64  { return b.acked.Load() }
func (b *MemBusBroker) NackedCount() int64 { return b.nacked.Load() }
func (b *MemBusBroker) ExtendCount() int64 { return b.extends.Load() }

func (b *MemBusBroker) DeadLetters() []DeadLetterRecord {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return slices.Clone(b.dlq)
}

type memBusStream struct {
	ctx       context.Context
	broker    *MemBusBroker
	topic     string
	sub       *memBusSub
	closeOnce sync.Once

	mu       sync.Mutex
	head     transport.StreamHead
	trailers message.Metadata
}

func (s *memBusStream) Context() context.Context { return s.ctx }

func (s *memBusStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *memBusStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	next := head.Clone()
	if next.Scheme == "" {
		next.Scheme = s.head.Scheme
	}
	if next.Path == "" {
		next.Path = s.head.Path
	}
	s.head = next
	s.mu.Unlock()
	return nil
}

func (s *memBusStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	if s.sub == nil {
		return nil, io.EOF
	}
	select {
	case <-s.sub.doneCh:
		return nil, io.EOF
	case <-s.broker.doneCh:
		return nil, io.EOF
	default:
	}
	select {
	case pkt := <-s.sub.ch:
		return pkt, nil
	case <-s.sub.doneCh:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, errors.From(ctx.Err())
	case <-s.broker.doneCh:
		return nil, io.EOF
	}
}

func (s *memBusStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	topic := s.topic
	if topic == "" && pkt != nil && pkt.Attrs != nil {
		topic = pkt.Attrs["mq.topic"]
	}
	if topic == "" {
		s.mu.Lock()
		topic = s.head.Path
		s.mu.Unlock()
	}
	return s.broker.Publish(ctx, topic, pkt)
}

func (s *memBusStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}

func (s *memBusStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *memBusStream) CloseWrite() error { return nil }

func (s *memBusStream) Close() error {
	s.closeOnce.Do(func() {
		if s.sub != nil {
			s.sub.close()
		}
		if s.broker != nil && s.sub != nil {
			s.broker.unsubscribe(s.sub)
		}
	})
	return nil
}

type memDelivery struct {
	broker  *MemBusBroker
	topic   string
	pkt     *transport.Packet
	mu      sync.Mutex
	settled bool
	action  string
}

func (d *memDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		if d.action == "ack" {
			return nil
		}
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	d.settled = true
	d.action = "ack"
	d.broker.acked.Add(1)
	return nil
}

func (d *memDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	act := "nack"
	if opts.Requeue {
		act = "requeue"
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		if d.action == act {
			return nil
		}
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	if !opts.Requeue {
		d.settled = true
		d.action = act
		d.broker.nacked.Add(1)
		return nil
	}
	if opts.DelayMS > 0 {
		timer := time.NewTimer(time.Duration(opts.DelayMS) * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.From(ctx.Err())
		case <-d.broker.doneCh:
			timer.Stop()
			return errors.New(errors.CodeUnavailable, "membus broker closed")
		}
	}
	d.broker.nacked.Add(1)
	if err := d.broker.Publish(ctx, d.topic, d.pkt); err != nil {
		d.broker.nacked.Add(-1)
		return err
	}
	d.settled = true
	d.action = act
	return nil
}

func (d *memDelivery) Extend(context.Context, int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	d.broker.extends.Add(1)
	return nil
}

func (d *memDelivery) DeadLetter(_ context.Context, reason error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		if d.action == "dead_letter" {
			return nil
		}
		return errors.New(errors.CodeFailedPrecondition, "delivery already settled")
	}
	d.broker.mu.Lock()
	d.broker.dlq = append(d.broker.dlq, DeadLetterRecord{
		Topic:  d.topic,
		Packet: clonePacket(d.pkt),
		Reason: reason,
	})
	d.broker.mu.Unlock()
	d.settled = true
	d.action = "dead_letter"
	return nil
}

func clonePacket(p *transport.Packet) *transport.Packet {
	if p == nil {
		return &transport.Packet{}
	}
	cp := *p
	cp.Headers = p.Headers.Clone()
	cp.Trailers = p.Trailers.Clone()
	cp.Payload = slices.Clone(p.Payload)
	if p.Attrs != nil {
		cp.Attrs = make(map[string]string, len(p.Attrs))
		for k, v := range p.Attrs {
			cp.Attrs[k] = v
		}
	}
	return &cp
}
