// Package kafkatransport implements a pure-Go Kafka ServerTransport and ClientTransport
// built on github.com/twmb/franz-go with explicit offset commit Delivery semantics
// and zero-loss graceful drain.
package kafkatransport

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	headerDLQReason        = "argos-dlq-reason"
	headerDLQOriginTopic   = "argos-dlq-origin-topic"
	headerDLQOriginPart    = "argos-dlq-partition"
	headerDLQOriginOffset  = "argos-dlq-offset"
	headerRedeliveryCount  = "argos-redelivery-count"
	headerReplyTo          = "ce-replyto"
)

// Options configures Kafka ServerTransport and ClientTransport instances.
type Options struct {
	Brokers        []string
	Topic          string
	Group          string
	DLQTopic       string
	MaxRecvMsgSize int
	TLSConfig      *tls.Config
	ClientOpts     []kgo.Opt
}

// Option customizes Kafka transport configuration.
type Option func(*Options)

// WithBrokers sets seed broker addresses.
func WithBrokers(brokers ...string) Option {
	return func(o *Options) { o.Brokers = append([]string(nil), brokers...) }
}

// WithTopic sets the primary topic for consumption or production.
func WithTopic(topic string) Option {
	return func(o *Options) { o.Topic = topic }
}

// WithGroup sets the Kafka consumer group ID.
func WithGroup(group string) Option {
	return func(o *Options) { o.Group = group }
}

// WithDLQTopic sets the dead-letter topic (defaults to <Topic>.dlq).
func WithDLQTopic(topic string) Option {
	return func(o *Options) { o.DLQTopic = topic }
}

// WithMaxRecvMsgSize bounds accepted inbound Kafka record payload size.
func WithMaxRecvMsgSize(n int) Option {
	return func(o *Options) { o.MaxRecvMsgSize = n }
}

// WithTLSConfig configures TLS for Kafka broker connections.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *Options) { o.TLSConfig = cfg }
}

// WithKafkaOpts appends raw franz-go kgo.Opt options.
func WithKafkaOpts(opts ...kgo.Opt) Option {
	return func(o *Options) { o.ClientOpts = append(o.ClientOpts, opts...) }
}

func defaultOptions(opts ...Option) Options {
	o := Options{
		MaxRecvMsgSize: transport.DefaultMaxRecvMsgSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.MaxRecvMsgSize <= 0 {
		o.MaxRecvMsgSize = transport.DefaultMaxRecvMsgSize
	}
	if o.DLQTopic == "" {
		if o.Topic != "" {
			o.DLQTopic = o.Topic + ".dlq"
		} else {
			o.DLQTopic = "argos.dlq"
		}
	}
	return o
}

// ServerTransport consumes Kafka topic records as a PacketStream with explicit Ack commits.
type ServerTransport struct {
	opts Options

	mu           sync.Mutex
	cl           *kgo.Client
	acceptCancel context.CancelFunc
	closed       bool
	stopped      chan struct{}
}

var (
	_ transport.ServerTransport = (*ServerTransport)(nil)
	_ plugin.Starter            = (*ServerTransport)(nil)
	_ plugin.ReadyChecker       = (*ServerTransport)(nil)
	_ plugin.Stopper            = (*ServerTransport)(nil)
)

// NewServerTransport builds a Kafka ServerTransport and initializes the consumer group client.
func NewServerTransport(opts ...Option) (*ServerTransport, error) {
	o := defaultOptions(opts...)
	st := &ServerTransport{
		opts:    o,
		stopped: make(chan struct{}),
	}
	if len(o.Brokers) > 0 {
		if err := st.Start(context.Background()); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (s *ServerTransport) Start(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cl != nil {
		return nil
	}
	if len(s.opts.Brokers) == 0 {
		return errors.New(errors.CodeInvalidArgument, "kafka ServerTransport requires at least one broker")
	}
	group := s.opts.Group
	if group == "" {
		group = "argos-consumer"
	}
	kopts := []kgo.Opt{
		kgo.SeedBrokers(s.opts.Brokers...),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
	}
	if s.opts.Topic != "" {
		kopts = append(kopts, kgo.ConsumeTopics(s.opts.Topic))
	}
	if s.opts.TLSConfig != nil {
		kopts = append(kopts, kgo.DialTLSConfig(s.opts.TLSConfig))
	}
	kopts = append(kopts, s.opts.ClientOpts...)

	cl, err := kgo.NewClient(kopts...)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed to create Kafka consumer client", err).
			WithRetryable(true)
	}
	s.cl = cl
	return nil
}

func (s *ServerTransport) Ready(ctx context.Context) error {
	s.mu.Lock()
	cl := s.cl
	s.mu.Unlock()
	if cl == nil {
		return errors.New(errors.CodeUnavailable, "Kafka ServerTransport client not started").
			WithRetryable(true)
	}
	if err := cl.Ping(ctx); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "Kafka broker ping failed", err).
			WithRetryable(true)
	}
	return nil
}

func (s *ServerTransport) Addr() string {
	return strings.Join(s.opts.Brokers, ",")
}

func (s *ServerTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "kafkatransport is a native PacketStream transport")
}

// ServePackets polls records one by one onto PacketStream and only closes the underlying Kafka client
// after onPacketStream exits (ensuring in-flight handlers finish CommitRecords / DLQ / replies).
func (s *ServerTransport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	if err := s.Start(ctx); err != nil {
		return err
	}

	s.mu.Lock()
	cl := s.cl
	opts := s.opts
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	acceptCtx, acceptCancel := context.WithCancel(ctx)
	s.acceptCancel = acceptCancel
	s.mu.Unlock()

	defer func() {
		acceptCancel()
		if cl != nil {
			_ = cl.Flush(context.Background())
		}
		s.mu.Lock()
		select {
		case <-s.stopped:
		default:
			close(s.stopped)
		}
		s.mu.Unlock()
	}()

	pktCh := make(chan *transport.Packet)
	errCh := make(chan error, 1)
	pumpDone := make(chan struct{})

	go func() {
		defer close(pktCh)
		defer close(pumpDone)
		for {
			if acceptCtx.Err() != nil {
				return
			}
			fetches := cl.PollRecords(acceptCtx, 1)
			if acceptCtx.Err() != nil {
				return
			}
			if errs := fetches.Errors(); len(errs) > 0 {
				var fatalErr error
				for _, fe := range errs {
					if fe.Err == context.Canceled || fe.Err == kgo.ErrClientClosed {
						return
					}
					fatalErr = fe.Err
				}
				if fatalErr != nil && fetches.NumRecords() == 0 {
					time.Sleep(15 * time.Millisecond)
					continue
				}
			}
			iter := fetches.RecordIter()
			for !iter.Done() {
				rec := iter.Next()
				if len(rec.Value) > opts.MaxRecvMsgSize {
					select {
					case errCh <- errors.Newf(errors.CodeResourceExhausted, "Kafka record size %d exceeds limit %d", len(rec.Value), opts.MaxRecvMsgSize).WithDomain(errors.DomainProtocol):
					default:
					}
					return
				}
				pkt := packetFromKafkaRecord(rec, cl, opts.DLQTopic, true)
				select {
				case pktCh <- pkt:
				case <-acceptCtx.Done():
					// Never commit unread records; remaining consumer group members resume from the uncommitted offset.
					return
				}
			}
		}
	}()

	ps := &kafkaPacketStream{
		ctx:      ctx,
		cl:       cl,
		topic:    opts.Topic,
		isServer: true,
		head: transport.StreamHead{
			Scheme: "kafka",
			Path:   opts.Topic,
		},
		pktCh: pktCh,
		errCh: errCh,
	}
	onPacketStream(ctx, ps)
	<-pumpDone
	return nil
}

// Close stops accepting/polling new Kafka records while leaving the client open for in-flight commits and replies.
func (s *ServerTransport) Close(_ context.Context) error {
	s.mu.Lock()
	s.closed = true
	cancel := s.acceptCancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// Stop halts polling, waits for in-flight commits to flush, and closes the underlying Kafka client.
func (s *ServerTransport) Stop(ctx context.Context) error {
	_ = s.Close(ctx)
	s.mu.Lock()
	started := s.acceptCancel != nil
	stopped := s.stopped
	cl := s.cl
	s.mu.Unlock()

	if started {
		select {
		case <-stopped:
		case <-ctx.Done():
		}
	}
	if cl != nil {
		_ = cl.Flush(context.Background())
		cl.Close()
		s.mu.Lock()
		s.cl = nil
		s.mu.Unlock()
	}
	return nil
}

// ClientTransport produces Kafka records and opens PacketStreams for reply consumption.
type ClientTransport struct {
	opts Options

	mu sync.Mutex
	cl *kgo.Client
}

var (
	_ transport.ClientTransport = (*ClientTransport)(nil)
	_ plugin.Starter            = (*ClientTransport)(nil)
	_ plugin.ReadyChecker       = (*ClientTransport)(nil)
	_ plugin.Stopper            = (*ClientTransport)(nil)
)

// NewClientTransport creates a Kafka ClientTransport producer client.
func NewClientTransport(opts ...Option) (*ClientTransport, error) {
	o := defaultOptions(opts...)
	ct := &ClientTransport{opts: o}
	if len(o.Brokers) > 0 {
		if err := ct.Start(context.Background()); err != nil {
			return nil, err
		}
	}
	return ct, nil
}

func (c *ClientTransport) Start(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cl != nil {
		return nil
	}
	if len(c.opts.Brokers) == 0 {
		return errors.New(errors.CodeInvalidArgument, "kafka ClientTransport requires at least one broker")
	}
	kopts := []kgo.Opt{
		kgo.SeedBrokers(c.opts.Brokers...),
		kgo.AllowAutoTopicCreation(),
	}
	if c.opts.TLSConfig != nil {
		kopts = append(kopts, kgo.DialTLSConfig(c.opts.TLSConfig))
	}
	kopts = append(kopts, c.opts.ClientOpts...)

	cl, err := kgo.NewClient(kopts...)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed to create Kafka producer client", err).
			WithRetryable(true)
	}
	c.cl = cl
	return nil
}

func (c *ClientTransport) Ready(ctx context.Context) error {
	c.mu.Lock()
	cl := c.cl
	c.mu.Unlock()
	if cl == nil {
		return errors.New(errors.CodeUnavailable, "Kafka ClientTransport not started").
			WithRetryable(true)
	}
	return cl.Ping(ctx)
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "kafkatransport is a native PacketStream transport")
}

func (c *ClientTransport) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	cl := c.cl
	opts := c.opts
	c.mu.Unlock()

	topic := head.Path
	if topic == "" {
		topic = target.Address
	}
	if topic == "" {
		topic = opts.Topic
	}

	replyTopic := ""
	if head.Attrs != nil {
		replyTopic = head.Attrs["mq.reply_to"]
	}
	if replyTopic == "" && head.Headers != nil {
		replyTopic = head.Headers.Get(headerReplyTo)
	}

	if replyTopic != "" {
		return c.openReplyStream(ctx, cl, topic, replyTopic, head, opts)
	}

	closedCh := make(chan *transport.Packet)
	close(closedCh)
	return &kafkaPacketStream{
		ctx:     ctx,
		cl:      cl,
		topic:   topic,
		maxSend: opts.MaxRecvMsgSize,
		head:    head.Clone(),
		pktCh:   closedCh,
	}, nil
}

func (c *ClientTransport) openReplyStream(ctx context.Context, prodCl *kgo.Client, pubTopic, subTopic string, head transport.StreamHead, opts Options) (*kafkaPacketStream, error) {
	subPS, err := c.Subscribe(ctx, subTopic, "")
	if err != nil {
		return nil, err
	}
	ks := subPS.(*kafkaPacketStream)
	return &kafkaPacketStream{
		ctx:      ctx,
		cl:       prodCl,
		topic:    pubTopic,
		maxSend:  opts.MaxRecvMsgSize,
		head:     head.Clone(),
		pktCh:    ks.pktCh,
		errCh:    ks.errCh,
		closeFun: ks.closeFun,
	}, nil
}

// Subscribe creates an independent Kafka PacketStream consumer for topic/group.
func (c *ClientTransport) Subscribe(ctx context.Context, topic, group string) (transport.PacketStream, error) {
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	kopts := []kgo.Opt{
		kgo.SeedBrokers(c.opts.Brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
	}
	hasGroup := group != ""
	if hasGroup {
		kopts = append(kopts, kgo.ConsumerGroup(group), kgo.DisableAutoCommit())
	}
	if c.opts.TLSConfig != nil {
		kopts = append(kopts, kgo.DialTLSConfig(c.opts.TLSConfig))
	}
	subCl, err := kgo.NewClient(kopts...)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to create Kafka subscribe client", err)
	}

	pktCh := make(chan *transport.Packet, 64)
	errCh := make(chan error, 1)
	subCtx, subCancel := context.WithCancel(ctx)
	maxRecv := c.opts.MaxRecvMsgSize
	dlqTopic := topic + ".dlq"
	if c.opts.DLQTopic != "" && topic == c.opts.Topic {
		dlqTopic = c.opts.DLQTopic
	}

	go func() {
		defer close(pktCh)
		for {
			if subCtx.Err() != nil {
				return
			}
			fetches := subCl.PollRecords(subCtx, 1)
			if subCtx.Err() != nil {
				return
			}
			iter := fetches.RecordIter()
			for !iter.Done() {
				rec := iter.Next()
				if len(rec.Value) > maxRecv {
					select {
					case errCh <- errors.Newf(errors.CodeResourceExhausted, "Kafka record size %d exceeds limit %d", len(rec.Value), maxRecv):
					default:
					}
					return
				}
				pkt := packetFromKafkaRecord(rec, subCl, dlqTopic, hasGroup)
				select {
				case pktCh <- pkt:
				case <-subCtx.Done():
					return
				}
			}
		}
	}()

	return &kafkaPacketStream{
		ctx:     ctx,
		cl:      subCl,
		topic:   topic,
		maxSend: maxRecv,
		head: transport.StreamHead{
			Scheme: "kafka",
			Path:   topic,
		},
		pktCh: pktCh,
		errCh: errCh,
		closeFun: func() {
			subCancel()
			subCl.Close()
		},
	}, nil
}

func (c *ClientTransport) Close(_ context.Context) error {
	c.mu.Lock()
	cl := c.cl
	c.cl = nil
	c.mu.Unlock()
	if cl != nil {
		_ = cl.Flush(context.Background())
		cl.Close()
	}
	return nil
}

func (c *ClientTransport) Stop(ctx context.Context) error {
	return c.Close(ctx)
}

// Descriptor exposes Kafka transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindTransport, Name: "kafka"},
		Version:     "0.1.0",
		Description: "Pure-Go Apache Kafka PacketStream transport via franz-go",
		New: func(_ context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			var opts []Option
			if cfg != nil {
				var dec struct {
					Brokers []string `json:"brokers"`
				}
				if err := cfg.Decode(&dec); err == nil && len(dec.Brokers) > 0 {
					opts = append(opts, WithBrokers(dec.Brokers...))
				} else if b := cfg.String("brokers", ""); b != "" {
					opts = append(opts, WithBrokers(strings.Split(b, ",")...))
				}
				if t := cfg.String("topic", ""); t != "" {
					opts = append(opts, WithTopic(t))
				}
				if g := cfg.String("group", ""); g != "" {
					opts = append(opts, WithGroup(g))
				}
				if dlq := cfg.String("dlq_topic", ""); dlq != "" {
					opts = append(opts, WithDLQTopic(dlq))
				}
			}
			return &ServerTransport{
				opts:    defaultOptions(opts...),
				stopped: make(chan struct{}),
			}, nil
		},
	}
}

type kafkaPacketStream struct {
	ctx      context.Context
	cl       *kgo.Client
	topic    string
	isServer bool
	maxSend  int
	head     transport.StreamHead
	trailers message.Metadata
	pktCh    <-chan *transport.Packet
	errCh    <-chan error
	closeFun func()
	mu       sync.Mutex
	closed   bool
}

func (s *kafkaPacketStream) Context() context.Context { return s.ctx }
func (s *kafkaPacketStream) Head() transport.StreamHead { return s.head.Clone() }
func (s *kafkaPacketStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.head = head.Clone()
	s.mu.Unlock()
	return nil
}
func (s *kafkaPacketStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}
func (s *kafkaPacketStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *kafkaPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case err := <-s.errCh:
		return nil, err
	default:
	}
	select {
	case pkt, ok := <-s.pktCh:
		if !ok {
			select {
			case err := <-s.errCh:
				return nil, err
			default:
			}
			return nil, io.EOF
		}
		return pkt, nil
	case err := <-s.errCh:
		return nil, err
	case <-ctx.Done():
		return nil, errors.From(ctx.Err())
	}
}

func (s *kafkaPacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	if s.maxSend > 0 && pkt != nil && len(pkt.Payload) > s.maxSend {
		return errors.Newf(errors.CodeResourceExhausted, "Kafka record payload %d exceeds limit %d", len(pkt.Payload), s.maxSend).
			WithDomain(errors.DomainProtocol)
	}
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}

	topic := ""
	if s.isServer && pkt != nil {
		if pkt.Attrs != nil {
			topic = pkt.Attrs["mq.reply_to"]
		}
		if topic == "" && pkt.Headers != nil {
			topic = pkt.Headers.Get(headerReplyTo)
		}
	}
	if topic == "" && s.topic != "" && !s.isServer {
		topic = s.topic
	}
	if topic == "" && pkt != nil && pkt.Attrs != nil {
		topic = pkt.Attrs["mq.topic"]
	}
	if topic == "" {
		topic = s.topic
	}
	if topic == "" {
		topic = s.head.Path
	}
	if topic == "" {
		return errors.New(errors.CodeInvalidArgument, "missing Kafka target topic")
	}

	rec := &kgo.Record{
		Topic: topic,
	}
	if pkt != nil {
		rec.Value = slices.Clone(pkt.Payload)
		if pkt.Attrs != nil && pkt.Attrs["mq.key"] != "" {
			rec.Key = []byte(pkt.Attrs["mq.key"])
		}
		rec.Headers = metaToRecordHeaders(pkt.Headers)
	}
	if err := s.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "Kafka ProduceSync failed", err).
			WithRetryable(true)
	}
	return nil
}

func (s *kafkaPacketStream) CloseWrite() error { return nil }

func (s *kafkaPacketStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	fn := s.closeFun
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
	return nil
}

type kafkaDelivery struct {
	cl       *kgo.Client
	rec      *kgo.Record
	dlqTopic string
	hasGroup bool
	done     atomic.Bool
}

func (d *kafkaDelivery) Ack(ctx context.Context) error {
	if !d.done.CompareAndSwap(false, true) {
		return nil
	}
	if !d.hasGroup {
		return nil
	}
	if err := d.cl.CommitRecords(ctx, d.rec); err != nil {
		d.done.Store(false)
		return errors.Wrap(errors.CodeUnavailable, "Kafka CommitRecords failed", err).
			WithRetryable(true)
	}
	return nil
}

func (d *kafkaDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	if !opts.Requeue || d.done.Load() {
		return nil
	}
	if opts.DelayMS > 0 {
		timer := time.NewTimer(time.Duration(opts.DelayMS) * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.From(ctx.Err())
		}
	}
	count := 1
	hdrs := make([]kgo.RecordHeader, 0, len(d.rec.Headers)+1)
	for _, h := range d.rec.Headers {
		if h.Key == headerRedeliveryCount {
			if n, err := strconv.Atoi(string(h.Value)); err == nil {
				count = n + 1
			}
			continue
		}
		hdrs = append(hdrs, kgo.RecordHeader{Key: h.Key, Value: slices.Clone(h.Value)})
	}
	hdrs = append(hdrs, kgo.RecordHeader{
		Key:   headerRedeliveryCount,
		Value: []byte(strconv.Itoa(count)),
	})
	repub := &kgo.Record{
		Topic:   d.rec.Topic,
		Key:     slices.Clone(d.rec.Key),
		Value:   slices.Clone(d.rec.Value),
		Headers: hdrs,
	}
	if err := d.cl.ProduceSync(ctx, repub).FirstErr(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "Kafka Nack requeue produce failed", err).
			WithRetryable(true)
	}
	d.done.Store(true)
	if d.hasGroup {
		if err := d.cl.CommitRecords(ctx, d.rec); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "Kafka Nack CommitRecords failed", err).
				WithRetryable(true)
		}
	}
	return nil
}

func (d *kafkaDelivery) Extend(context.Context, int64) error { return nil }

func (d *kafkaDelivery) DeadLetter(ctx context.Context, reason error) error {
	if !d.done.CompareAndSwap(false, true) {
		return nil
	}
	hdrs := make([]kgo.RecordHeader, 0, len(d.rec.Headers)+4)
	for _, h := range d.rec.Headers {
		hdrs = append(hdrs, kgo.RecordHeader{Key: h.Key, Value: slices.Clone(h.Value)})
	}
	hdrs = append(hdrs,
		kgo.RecordHeader{Key: headerDLQOriginTopic, Value: []byte(d.rec.Topic)},
		kgo.RecordHeader{Key: headerDLQOriginPart, Value: []byte(fmt.Sprintf("%d", d.rec.Partition))},
		kgo.RecordHeader{Key: headerDLQOriginOffset, Value: []byte(fmt.Sprintf("%d", d.rec.Offset))},
	)
	if reason != nil {
		hdrs = append(hdrs, kgo.RecordHeader{Key: headerDLQReason, Value: []byte(reason.Error())})
	}
	dlqRec := &kgo.Record{
		Topic:   d.dlqTopic,
		Key:     slices.Clone(d.rec.Key),
		Value:   slices.Clone(d.rec.Value),
		Headers: hdrs,
	}
	if err := d.cl.ProduceSync(ctx, dlqRec).FirstErr(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "Kafka DLQ produce failed", err)
	}
	if d.hasGroup {
		if err := d.cl.CommitRecords(ctx, d.rec); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "Kafka CommitRecords after DLQ failed", err)
		}
	}
	return nil
}

func packetFromKafkaRecord(rec *kgo.Record, cl *kgo.Client, dlqTopic string, hasGroup bool) *transport.Packet {
	hdrs := recordHeadersToMeta(rec.Headers)
	attrs := map[string]string{
		"mq.topic":     rec.Topic,
		"mq.partition": fmt.Sprintf("%d", rec.Partition),
		"mq.offset":    fmt.Sprintf("%d", rec.Offset),
	}
	if len(rec.Key) > 0 {
		attrs["mq.key"] = string(rec.Key)
	}
	if rt := hdrs.Get(headerReplyTo); rt != "" {
		attrs["mq.reply_to"] = rt
	}
	return &transport.Packet{
		Headers: hdrs,
		Attrs:   attrs,
		Payload: slices.Clone(rec.Value),
		Delivery: &kafkaDelivery{
			cl:       cl,
			rec:      rec,
			dlqTopic: dlqTopic,
			hasGroup: hasGroup,
		},
	}
}

func recordHeadersToMeta(hdrs []kgo.RecordHeader) message.Metadata {
	out := make(message.Metadata, len(hdrs))
	for _, h := range hdrs {
		out.Add(strings.ToLower(h.Key), string(h.Value))
	}
	return out
}

func metaToRecordHeaders(md message.Metadata) []kgo.RecordHeader {
	if len(md) == 0 {
		return nil
	}
	var out []kgo.RecordHeader
	for k, vals := range md {
		for _, v := range vals {
			out = append(out, kgo.RecordHeader{
				Key:   k,
				Value: []byte(v),
			})
		}
	}
	return out
}
