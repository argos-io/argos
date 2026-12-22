// Package kafkatransport implements a pure-Go Kafka ServerTransport and ClientTransport
// built on github.com/twmb/franz-go with explicit offset commit Delivery semantics
// and zero-loss graceful drain.
package kafkatransport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	headerDLQReason       = "argos-dlq-reason"
	headerDLQOriginTopic  = "argos-dlq-origin-topic"
	headerDLQOriginPart   = "argos-dlq-partition"
	headerDLQOriginOffset = "argos-dlq-offset"
	headerRedeliveryCount = "argos-redelivery-count"
	headerReplyTo         = "ce-replyto"
)

// Options configures Kafka ServerTransport and ClientTransport instances.
type Options struct {
	Brokers        []string
	Topic          string
	Group          string
	DLQTopic       string
	MaxRecvMsgSize int
	MaxSendMsgSize int
	TLSConfig      *tls.Config
	ClientOpts     []kgo.Opt
	// MaxRedeliveries bounds Nack(Requeue) republishes per record; once
	// exceeded the record is dead-lettered instead (default 5).
	MaxRedeliveries int
	// MaxPendingPerPartition bounds the maximum number of uncommitted in-flight
	// records tracked per partition before consumption applies backpressure
	// until the partition watermark advances (default DefaultMaxPendingPerPartition).
	MaxPendingPerPartition int
	// AllowedReplyPrefixes restricts server-side reply_to destination topics.
	// When empty, only the service's own reply topic prefix (<Topic>.reply) is
	// permitted; replies to other topics are dropped with a warning log.
	AllowedReplyPrefixes []string
	// Logger receives operational warnings such as skipped oversized records
	// and fetch errors (defaults to slog.Default()).
	Logger *slog.Logger
}

// DefaultMaxPendingPerPartition is the default per-partition uncommitted watermark window cap.
const DefaultMaxPendingPerPartition = 1024

const (
	defaultMaxRedeliveries = 5
	fetchBackoffMin        = 20 * time.Millisecond
	fetchBackoffMax        = 2 * time.Second
	// defaultFlushTimeout bounds producer flushes on shutdown when the caller's
	// context carries no deadline.
	defaultFlushTimeout = 10 * time.Second
	// Each DLQ attempt is bounded; retry until success or pump cancellation.
	oversizedDLQTimeout = 30 * time.Second
)

// Option customizes Kafka transport configuration.
type Option func(*Options)

// WithMaxRedeliveries bounds Nack(Requeue) republishes per record before the
// record is dead-lettered (default 5).
func WithMaxRedeliveries(n int) Option {
	return func(o *Options) { o.MaxRedeliveries = n }
}

// WithMaxPendingPerPartition bounds the per-partition uncommitted offset window
// before consumption pauses awaiting watermark advancement (default 1024).
func WithMaxPendingPerPartition(n int) Option {
	return func(o *Options) { o.MaxPendingPerPartition = n }
}

// WithAllowedReplyPrefixes configures the topic prefixes a ServerTransport is
// allowed to publish reply_to responses to (pass "*" to permit any topic).
// Defaults to "<Topic>.reply".
func WithAllowedReplyPrefixes(prefixes ...string) Option {
	return func(o *Options) {
		o.AllowedReplyPrefixes = append([]string(nil), prefixes...)
	}
}

// WithLogger sets the logger used for operational warnings.
func WithLogger(l *slog.Logger) Option {
	return func(o *Options) { o.Logger = l }
}

func (o Options) logger() *slog.Logger {
	if o.Logger != nil {
		return o.Logger
	}
	return slog.Default()
}

func (o Options) effectiveReplyPrefixes() []string {
	if len(o.AllowedReplyPrefixes) > 0 {
		return slices.Clone(o.AllowedReplyPrefixes)
	}
	if o.Topic != "" {
		return []string{o.Topic + ".reply"}
	}
	return nil
}

func isAllowedReplyTarget(target string, prefixes []string) bool {
	if target == "" {
		return false
	}
	for _, p := range prefixes {
		if p == "" {
			continue
		}
		if p == "*" {
			return true
		}
		if strings.HasSuffix(p, ".") || strings.HasSuffix(p, "-") || strings.HasSuffix(p, "_") || strings.HasSuffix(p, "/") {
			if strings.HasPrefix(target, p) {
				return true
			}
			continue
		}
		if target == p ||
			strings.HasPrefix(target, p+".") ||
			strings.HasPrefix(target, p+"-") ||
			strings.HasPrefix(target, p+"_") {
			return true
		}
	}
	return false
}

// fetchBackoff is a per-pump exponential backoff for persistent fetch errors.
type fetchBackoff struct{ cur time.Duration }

func (b *fetchBackoff) reset() { b.cur = 0 }

// wait sleeps for the next backoff step; it returns false if ctx ended first.
func (b *fetchBackoff) wait(ctx context.Context) bool {
	if b.cur == 0 {
		b.cur = fetchBackoffMin
	} else if b.cur *= 2; b.cur > fetchBackoffMax {
		b.cur = fetchBackoffMax
	}
	t := time.NewTimer(b.cur)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// pollErrors classifies fetch errors: closed reports a closed client or
// canceled context, err is the last other fetch error (if any).
func pollErrors(fetches kgo.Fetches) (closed bool, err error) {
	for _, fe := range fetches.Errors() {
		if stderrors.Is(fe.Err, context.Canceled) || stderrors.Is(fe.Err, kgo.ErrClientClosed) {
			return true, nil
		}
		err = fe.Err
	}
	return false, err
}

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

// WithMaxSendMsgSize bounds outbound Kafka record payload size (defaults to transport.DefaultMaxSendMsgSize).
func WithMaxSendMsgSize(n int) Option {
	return func(o *Options) { o.MaxSendMsgSize = n }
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
		MaxSendMsgSize: transport.DefaultMaxSendMsgSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.MaxRecvMsgSize <= 0 {
		o.MaxRecvMsgSize = transport.DefaultMaxRecvMsgSize
	}
	if o.MaxSendMsgSize <= 0 {
		o.MaxSendMsgSize = transport.DefaultMaxSendMsgSize
	}
	if o.MaxRedeliveries <= 0 {
		o.MaxRedeliveries = defaultMaxRedeliveries
	}
	if o.MaxPendingPerPartition <= 0 {
		o.MaxPendingPerPartition = DefaultMaxPendingPerPartition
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

// ServerTransport consumes Kafka topic records as a PacketStream with explicit
// per-partition contiguous watermark Ack commits (at-least-once semantics).
type ServerTransport struct {
	opts Options

	mu           sync.Mutex
	cl           *kgo.Client
	tracker      *watermarkTracker
	acceptCancel context.CancelFunc
	// flushCancel aborts ServePackets' final producer flush once Stop's
	// context expires, so shutdown is bounded.
	flushCancel context.CancelFunc
	serving     bool
	closed      bool
	stopped     chan struct{}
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
	onRevoke := func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
		s.mu.Lock()
		tr := s.tracker
		s.mu.Unlock()
		if tr != nil {
			tr.revoke(revoked)
		}
	}
	kopts := []kgo.Opt{
		kgo.SeedBrokers(s.opts.Brokers...),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
		kgo.OnPartitionsRevoked(onRevoke),
		kgo.OnPartitionsLost(onRevoke),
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
	s.tracker = newWatermarkTrackerWithLimit(s.opts.MaxPendingPerPartition, func(commitCtx context.Context, rec *kgo.Record) error {
		return cl.CommitRecords(commitCtx, rec)
	})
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
	tracker := s.tracker
	opts := s.opts
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	acceptCtx, acceptCancel := context.WithCancel(ctx)
	// Bounded by Stop(ctx) (flushCancel fires when Stop's context expires) and
	// by defaultFlushTimeout when ServePackets ends without a Stop.
	flushCtx, flushCancel := context.WithTimeout(context.Background(), defaultFlushTimeout)
	s.acceptCancel = acceptCancel
	s.flushCancel = flushCancel
	s.serving = true
	s.mu.Unlock()

	defer func() {
		acceptCancel()
		if cl != nil {
			_ = cl.Flush(flushCtx)
		}
		flushCancel()
		var closeCl *kgo.Client
		s.mu.Lock()
		s.serving = false
		if s.closed && s.cl != nil {
			closeCl = s.cl
			s.cl = nil
		}
		select {
		case <-s.stopped:
		default:
			close(s.stopped)
		}
		s.mu.Unlock()
		if closeCl != nil {
			closeCl.Close()
		}
	}()

	pktCh := make(chan *transport.Packet)
	errCh := make(chan error, 1)
	pumpDone := make(chan struct{})

	go func() {
		defer close(pktCh)
		defer close(pumpDone)
		var backoff fetchBackoff
		for {
			if acceptCtx.Err() != nil {
				return
			}
			fetches := cl.PollRecords(acceptCtx, 1)
			if acceptCtx.Err() != nil {
				return
			}
			closed, fetchErr := pollErrors(fetches)
			if closed {
				return
			}
			if fetchErr != nil && fetches.NumRecords() == 0 {
				opts.logger().Warn("argos/kafka: fetch failed, backing off", "topic", opts.Topic, "error", fetchErr)
				if !backoff.wait(acceptCtx) {
					return
				}
				continue
			}
			backoff.reset()
			iter := fetches.RecordIter()
			for !iter.Done() {
				rec := iter.Next()
				if !tracker.waitAndTrack(acceptCtx, rec) {
					return
				}
				if len(rec.Value) > opts.MaxRecvMsgSize {
					skipOversizedRecord(acceptCtx, cl, tracker, rec, true, opts.DLQTopic, opts)
					continue
				}
				pkt := packetFromKafkaRecord(rec, cl, tracker, opts.DLQTopic, true, opts.MaxRedeliveries)
				select {
				case pktCh <- pkt:
				case <-acceptCtx.Done():
					tracker.untrack(rec)
					// Never commit unread records; remaining consumer group members resume from the uncommitted offset.
					return
				}
			}
		}
	}()

	ps := &kafkaPacketStream{
		ctx:                  ctx,
		cl:                   cl,
		topic:                opts.Topic,
		isServer:             true,
		allowedReplyPrefixes: opts.effectiveReplyPrefixes(),
		logger:               opts.logger(),
		maxSend:              opts.MaxSendMsgSize,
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

// Close stops accepting/polling new Kafka records and closes the underlying
// Kafka client once ServePackets is not active (or immediately when used standalone).
func (s *ServerTransport) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	cancel := s.acceptCancel
	var closeCl *kgo.Client
	if !s.serving && s.cl != nil {
		closeCl = s.cl
		s.cl = nil
	}
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if closeCl != nil {
		_ = boundedFlush(ctx, closeCl)
		closeCl.Close()
	}
	return nil
}

// Stop halts polling, waits for in-flight commits to flush, and closes the underlying Kafka client.
// Waiting and flushing are bounded by ctx.
func (s *ServerTransport) Stop(ctx context.Context) error {
	_ = s.Close(ctx)
	s.mu.Lock()
	started := s.acceptCancel != nil
	stopped := s.stopped
	flushCancel := s.flushCancel
	s.mu.Unlock()

	if started {
		select {
		case <-stopped:
		case <-ctx.Done():
			if flushCancel != nil {
				flushCancel()
			}
		}
	}
	s.mu.Lock()
	closeCl := s.cl
	s.cl = nil
	s.mu.Unlock()
	if closeCl != nil {
		_ = boundedFlush(ctx, closeCl)
		closeCl.Close()
	}
	return nil
}

// ClientTransport produces Kafka records and opens PacketStreams for reply consumption.
type ClientTransport struct {
	opts Options

	mu             sync.Mutex
	cl             *kgo.Client
	replyConsumers map[string]*sharedReplyConsumer
}

var (
	_ transport.ClientTransport = (*ClientTransport)(nil)
	_ plugin.Starter            = (*ClientTransport)(nil)
	_ plugin.ReadyChecker       = (*ClientTransport)(nil)
	_ plugin.Stopper            = (*ClientTransport)(nil)
)

const headerCloudEventsCorrID = "ce-correlationid"

func extractCorrID(md message.Metadata) string {
	if len(md) == 0 {
		return ""
	}
	if id := md.Get(peer.HeaderCorrelationID); id != "" {
		return id
	}
	return md.Get(headerCloudEventsCorrID)
}

type replyWaiter struct {
	ch      chan *transport.Packet
	corrIDs []string
	closed  bool
}

type sharedReplyConsumer struct {
	topic     string
	cl        *kgo.Client
	cancel    context.CancelFunc
	done      chan struct{}
	readyCh   chan struct{}
	readyOnce sync.Once
	logger    *slog.Logger

	mu         sync.Mutex
	closed     bool
	byCorrID   map[string]*replyWaiter
	unkeyed    map[*replyWaiter]struct{}
	allWaiters map[*replyWaiter]struct{}
}

func (r *sharedReplyConsumer) register(corrID string) (*replyWaiter, error) {
	w := &replyWaiter{ch: make(chan *transport.Packet, 64)}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New(errors.CodeUnavailable, "Kafka shared reply consumer closed").
			WithRetryable(true)
	}
	r.allWaiters[w] = struct{}{}
	if corrID != "" {
		w.corrIDs = append(w.corrIDs, corrID)
		r.byCorrID[corrID] = w
	} else {
		r.unkeyed[w] = struct{}{}
	}
	return w, nil
}

func (r *sharedReplyConsumer) bindCorrID(w *replyWaiter, corrID string) {
	if r == nil || w == nil || corrID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || w.closed {
		return
	}
	delete(r.unkeyed, w)
	if !slices.Contains(w.corrIDs, corrID) {
		w.corrIDs = append(w.corrIDs, corrID)
	}
	r.byCorrID[corrID] = w
}

func (r *sharedReplyConsumer) unregister(w *replyWaiter) {
	if r == nil || w == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.closed {
		return
	}
	w.closed = true
	delete(r.allWaiters, w)
	delete(r.unkeyed, w)
	for _, cid := range w.corrIDs {
		if r.byCorrID[cid] == w {
			delete(r.byCorrID, cid)
		}
	}
	w.corrIDs = nil
	close(w.ch)
}

func (r *sharedReplyConsumer) dispatch(pkt *transport.Packet) {
	cid := extractCorrID(pkt.Headers)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	var target *replyWaiter
	if cid != "" {
		if w, ok := r.byCorrID[cid]; ok && !w.closed {
			target = w
		}
	}
	if target == nil && len(r.allWaiters) == 1 {
		for w := range r.allWaiters {
			if !w.closed {
				target = w
			}
		}
	} else if target == nil && cid == "" && len(r.unkeyed) == 1 {
		for w := range r.unkeyed {
			if !w.closed {
				target = w
			}
		}
	}
	if target == nil {
		return
	}
	select {
	case target.ch <- pkt:
	default:
		r.logger.Warn("argos/kafka: dropping reply packet due to full waiter buffer", "topic", r.topic, "corr_id", cid)
	}
}

func (r *sharedReplyConsumer) run(ctx context.Context, dlqTopic string, opts Options) {
	defer close(r.done)
	defer r.closeWaiters()
	maxRecv := opts.MaxRecvMsgSize
	var backoff fetchBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		fetches := r.cl.PollRecords(ctx, 16)
		if ctx.Err() != nil {
			return
		}
		closed, fetchErr := pollErrors(fetches)
		if closed {
			return
		}
		if fetchErr != nil && fetches.NumRecords() == 0 {
			opts.logger().Warn("argos/kafka: reply fetch failed, backing off", "topic", r.topic, "error", fetchErr)
			if !backoff.wait(ctx) {
				return
			}
			continue
		}
		backoff.reset()
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			if len(rec.Value) > maxRecv {
				opts.logger().Warn("argos/kafka: dropping oversized reply record",
					"code", errors.CodeResourceExhausted.String(), "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset,
					"size", len(rec.Value), "limit", maxRecv)
				continue
			}
			pkt := packetFromKafkaRecord(rec, r.cl, nil, dlqTopic, false, opts.MaxRedeliveries)
			r.dispatch(pkt)
		}
	}
}

func (r *sharedReplyConsumer) closeWaiters() {
	r.mu.Lock()
	r.closed = true
	for w := range r.allWaiters {
		if !w.closed {
			w.closed = true
			close(w.ch)
		}
	}
	clear(r.allWaiters)
	clear(r.unkeyed)
	clear(r.byCorrID)
	r.mu.Unlock()
}

func (r *sharedReplyConsumer) close(ctx context.Context) {
	r.closeWaiters()
	r.cancel()
	r.cl.Close()
	if ctx == nil {
		<-r.done
		return
	}
	select {
	case <-r.done:
	case <-ctx.Done():
	}
}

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

	inHead := head.Clone()
	if inHead.Scheme == "" {
		inHead.Scheme = "kafka"
	}
	if inHead.Path == "" {
		inHead.Path = topic
	}

	if replyTopic != "" {
		return c.openReplyStream(ctx, cl, topic, replyTopic, inHead, opts)
	}

	closedCh := make(chan *transport.Packet)
	close(closedCh)
	return &kafkaPacketStream{
		ctx:     ctx,
		cl:      cl,
		topic:   topic,
		maxSend: opts.MaxSendMsgSize,
		head:    inHead,
		pktCh:   closedCh,
	}, nil
}

// replyReadyHook signals readyCh once franz-go completes Metadata and
// ListOffsets(AtEnd) and writes the first Fetch request (Kafka API key 1).
// Direct (non-group) consumers cannot use kgo.OnPartitionsAssigned.
type replyReadyHook struct {
	once    *sync.Once
	readyCh chan struct{}
}

func (h *replyReadyHook) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	const kafkaFetchAPIKey = 1
	if err == nil && key == kafkaFetchAPIKey {
		h.once.Do(func() { close(h.readyCh) })
	}
}

func (c *ClientTransport) getOrCreateReplyConsumer(subTopic string, opts Options) (*sharedReplyConsumer, error) {
	c.mu.Lock()
	if c.cl == nil {
		c.mu.Unlock()
		return nil, errors.New(errors.CodeUnavailable, "Kafka ClientTransport is closed").
			WithRetryable(true)
	}
	if rc, ok := c.replyConsumers[subTopic]; ok {
		c.mu.Unlock()
		return rc, nil
	}
	c.mu.Unlock()

	readyCh := make(chan struct{})
	rc := &sharedReplyConsumer{
		topic:      subTopic,
		done:       make(chan struct{}),
		readyCh:    readyCh,
		logger:     opts.logger(),
		byCorrID:   make(map[string]*replyWaiter),
		unkeyed:    make(map[*replyWaiter]struct{}),
		allWaiters: make(map[*replyWaiter]struct{}),
	}
	kopts := []kgo.Opt{
		kgo.SeedBrokers(opts.Brokers...),
		kgo.ConsumeTopics(subTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.AllowAutoTopicCreation(),
		kgo.WithHooks(&replyReadyHook{once: &rc.readyOnce, readyCh: readyCh}),
	}
	if opts.TLSConfig != nil {
		kopts = append(kopts, kgo.DialTLSConfig(opts.TLSConfig))
	}
	// Apply the same SASL, dialer and TLS options as the producer.
	kopts = append(kopts, opts.ClientOpts...)
	subCl, err := kgo.NewClient(kopts...)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to create Kafka shared reply client", err)
	}
	rc.cl = subCl

	c.mu.Lock()
	if c.cl == nil {
		c.mu.Unlock()
		subCl.Close()
		return nil, errors.New(errors.CodeUnavailable, "Kafka ClientTransport is closed").
			WithRetryable(true)
	}
	if existing, ok := c.replyConsumers[subTopic]; ok {
		c.mu.Unlock()
		subCl.Close()
		return existing, nil
	}
	if c.replyConsumers == nil {
		c.replyConsumers = make(map[string]*sharedReplyConsumer)
	}
	subCtx, subCancel := context.WithCancel(context.Background())
	rc.cancel = subCancel
	c.replyConsumers[subTopic] = rc
	c.mu.Unlock()

	dlqTopic := subTopic + ".dlq"
	if opts.DLQTopic != "" && subTopic == opts.Topic {
		dlqTopic = opts.DLQTopic
	}
	go rc.run(subCtx, dlqTopic, opts)
	return rc, nil
}

func (c *ClientTransport) openReplyStream(ctx context.Context, prodCl *kgo.Client, pubTopic, subTopic string, head transport.StreamHead, opts Options) (*kafkaPacketStream, error) {
	rc, err := c.getOrCreateReplyConsumer(subTopic, opts)
	if err != nil {
		return nil, err
	}
	w, err := rc.register(extractCorrID(head.Headers))
	if err != nil {
		return nil, err
	}
	select {
	case <-rc.readyCh:
	case <-rc.done:
		rc.unregister(w)
		return nil, errors.New(errors.CodeUnavailable, "Kafka shared reply consumer stopped before ready").
			WithRetryable(true)
	case <-ctx.Done():
		rc.unregister(w)
		return nil, errors.From(ctx.Err())
	}
	return &kafkaPacketStream{
		ctx:           ctx,
		cl:            prodCl,
		topic:         pubTopic,
		maxSend:       opts.MaxSendMsgSize,
		head:          head.Clone(),
		pktCh:         w.ch,
		replyConsumer: rc,
		replyWaiter:   w,
		closeFun: func() {
			rc.unregister(w)
		},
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
	var tracker *watermarkTracker
	var subCl *kgo.Client
	if hasGroup {
		tracker = newWatermarkTrackerWithLimit(c.opts.MaxPendingPerPartition, func(commitCtx context.Context, rec *kgo.Record) error { return subCl.CommitRecords(commitCtx, rec) })
		onRevoke := func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			tracker.revoke(revoked)
		}
		kopts = append(kopts, kgo.OnPartitionsRevoked(onRevoke), kgo.OnPartitionsLost(onRevoke))
	}
	// Apply the same SASL, dialer and TLS options as the producer.
	kopts = append(kopts, c.opts.ClientOpts...)
	var err error
	subCl, err = kgo.NewClient(kopts...)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to create Kafka subscribe client", err)
	}

	pktCh := make(chan *transport.Packet, 64)
	errCh := make(chan error, 1)
	subCtx, subCancel := context.WithCancel(ctx)
	opts := c.opts
	maxRecv := opts.MaxRecvMsgSize
	dlqTopic := topic + ".dlq"
	if opts.DLQTopic != "" && topic == opts.Topic {
		dlqTopic = opts.DLQTopic
	}

	go func() {
		defer close(pktCh)
		var backoff fetchBackoff
		for {
			if subCtx.Err() != nil {
				return
			}
			fetches := subCl.PollRecords(subCtx, 1)
			if subCtx.Err() != nil {
				return
			}
			closed, fetchErr := pollErrors(fetches)
			if closed {
				return
			}
			if fetchErr != nil && fetches.NumRecords() == 0 {
				opts.logger().Warn("argos/kafka: subscribe fetch failed, backing off", "topic", topic, "error", fetchErr)
				if !backoff.wait(subCtx) {
					return
				}
				continue
			}
			backoff.reset()
			iter := fetches.RecordIter()
			for !iter.Done() {
				rec := iter.Next()
				if tracker != nil {
					if !tracker.waitAndTrack(subCtx, rec) {
						return
					}
				}
				if len(rec.Value) > maxRecv {
					skipOversizedRecord(subCtx, subCl, tracker, rec, hasGroup, dlqTopic, opts)
					continue
				}
				pkt := packetFromKafkaRecord(rec, subCl, tracker, dlqTopic, hasGroup, opts.MaxRedeliveries)
				select {
				case pktCh <- pkt:
				case <-subCtx.Done():
					if tracker != nil {
						tracker.untrack(rec)
					}
					return
				}
			}
		}
	}()

	return &kafkaPacketStream{
		ctx:     ctx,
		cl:      subCl,
		topic:   topic,
		maxSend: opts.MaxSendMsgSize,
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

// Close flushes buffered records and closes the producer and shared reply consumers.
// The flush is bounded by ctx, or by defaultFlushTimeout when ctx has no deadline,
// so an unreachable broker cannot block shutdown forever.
func (c *ClientTransport) Close(ctx context.Context) error {
	c.mu.Lock()
	cl := c.cl
	c.cl = nil
	consumers := c.replyConsumers
	c.replyConsumers = nil
	c.mu.Unlock()
	for _, rc := range consumers {
		rc.close(ctx)
	}
	if cl != nil {
		_ = boundedFlush(ctx, cl)
		cl.Close()
	}
	return nil
}

// boundedFlush flushes cl, bounded by ctx or defaultFlushTimeout when ctx has
// no deadline. Records still buffered when the bound expires are abandoned by
// the subsequent Close.
func boundedFlush(ctx context.Context, cl *kgo.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultFlushTimeout)
		defer cancel()
	}
	return cl.Flush(ctx)
}

func (c *ClientTransport) Stop(ctx context.Context) error {
	return c.Close(ctx)
}

var kafkaConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"brokers": {
			"type": "array",
			"items": { "type": "string" },
			"x-mutability": "static",
			"description": "Kafka seed broker addresses."
		},
		"topic": {
			"type": "string",
			"x-mutability": "static",
			"description": "Primary Kafka topic for consumption or production."
		},
		"group": {
			"type": "string",
			"x-mutability": "static",
			"description": "Kafka consumer group ID."
		},
		"dlq_topic": {
			"type": "string",
			"x-mutability": "static",
			"description": "Dead-letter topic for failed records (defaults to <topic>.dlq)."
		},
		"max_recv_msg_size": {
			"type": "integer",
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum accepted inbound Kafka record payload size in bytes."
		},
		"max_send_msg_size": {
			"type": "integer",
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum outbound Kafka record payload size in bytes."
		},
		"max_redeliveries": {
			"type": "integer",
			"default": 5,
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum Nack(Requeue) republishes per record before dead-lettering."
		},
		"max_pending_per_partition": {
			"type": "integer",
			"default": 1024,
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum uncommitted in-flight records tracked per partition."
		},
		"allowed_reply_prefixes": {
			"type": "array",
			"items": { "type": "string" },
			"x-mutability": "static",
			"description": "Permitted server-side reply_to destination topic prefixes."
		}
	}
}`)

func stringList(cfg config.Decoder, key string) []string {
	v, ok := cfg.Get(key)
	if !ok || v == nil {
		return nil
	}
	var out []string
	add := func(s string) {
		for _, tok := range strings.Split(s, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				out = append(out, t)
			}
		}
	}
	switch vv := v.(type) {
	case string:
		add(vv)
	case []string:
		for _, s := range vv {
			add(s)
		}
	case []any:
		for _, e := range vv {
			if s, ok := e.(string); ok {
				add(s)
			}
		}
	}
	return out
}

// Descriptor exposes Kafka transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindTransport, Name: "kafka"},
		Version:      "0.1.0",
		Description:  "Pure-Go Apache Kafka PacketStream transport via franz-go",
		ConfigSchema: kafkaConfigSchema,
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
				if n := cfg.Int("max_recv_msg_size", 0); n > 0 {
					opts = append(opts, WithMaxRecvMsgSize(n))
				}
				if n := cfg.Int("max_send_msg_size", 0); n > 0 {
					opts = append(opts, WithMaxSendMsgSize(n))
				}
				if n := cfg.Int("max_redeliveries", 0); n > 0 {
					opts = append(opts, WithMaxRedeliveries(n))
				}
				if n := cfg.Int("max_pending_per_partition", 0); n > 0 {
					opts = append(opts, WithMaxPendingPerPartition(n))
				}
				if prefixes := stringList(cfg, "allowed_reply_prefixes"); len(prefixes) > 0 {
					opts = append(opts, WithAllowedReplyPrefixes(prefixes...))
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
	ctx                  context.Context
	cl                   *kgo.Client
	topic                string
	isServer             bool
	allowedReplyPrefixes []string
	logger               *slog.Logger
	maxSend              int
	head                 transport.StreamHead
	respHead             transport.StreamHead
	trailers             message.Metadata
	pktCh                <-chan *transport.Packet
	errCh                <-chan error
	replyConsumer        *sharedReplyConsumer
	replyWaiter          *replyWaiter
	closeFun             func()
	mu                   sync.Mutex
	closed               bool
}

func (s *kafkaPacketStream) Context() context.Context { return s.ctx }

func (s *kafkaPacketStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *kafkaPacketStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.respHead = head.Clone()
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
	maxSend := s.maxSend
	if maxSend <= 0 {
		maxSend = transport.DefaultMaxSendMsgSize
	}
	if pkt != nil && len(pkt.Payload) > maxSend {
		return errors.Newf(errors.CodeResourceExhausted, "Kafka record payload %d exceeds limit %d", len(pkt.Payload), maxSend).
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
		if topic != "" && !isAllowedReplyTarget(topic, s.allowedReplyPrefixes) {
			logger := s.logger
			if logger == nil {
				logger = slog.Default()
			}
			logger.Warn("argos/kafka: dropping reply to disallowed reply_to topic",
				"reply_to", topic, "allowed_prefixes", s.allowedReplyPrefixes)
			return nil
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
		topic = s.Head().Path
	}
	if topic == "" {
		return errors.New(errors.CodeInvalidArgument, "missing Kafka target topic")
	}

	rec := &kgo.Record{
		Topic: topic,
	}
	if pkt != nil {
		if s.replyConsumer != nil && s.replyWaiter != nil {
			if cid := extractCorrID(pkt.Headers); cid != "" {
				s.replyConsumer.bindCorrID(s.replyWaiter, cid)
			}
		}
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

type topicPartition struct {
	topic     string
	partition int32
}

type partitionWindow struct {
	revoked   chan struct{} // allocated only for deferred deliveries
	commitMu  sync.Mutex
	isRevoked bool
	pending   []*kgo.Record
	settled   map[int64]*kgo.Record
}

// watermarkTracker enforces at-least-once Kafka offset commits under concurrent
// processing. For each topic/partition, only the highest contiguous offset whose
// preceding records have all settled (Ack, Nack-requeue, DeadLetter, or oversized
// skip) is committed to the broker. Out-of-order settlements are buffered, and
// unsettled or non-requeued Nacked records hold back the partition watermark.
type watermarkTracker struct {
	mu         sync.Mutex
	partitions map[topicPartition]*partitionWindow
	maxPending int
	notifyCh   chan struct{}
	commitFn   func(context.Context, *kgo.Record) error
}

func newWatermarkTracker(commitFn func(context.Context, *kgo.Record) error) *watermarkTracker {
	return newWatermarkTrackerWithLimit(0, commitFn)
}

func newWatermarkTrackerWithLimit(maxPending int, commitFn func(context.Context, *kgo.Record) error) *watermarkTracker {
	return &watermarkTracker{
		partitions: make(map[topicPartition]*partitionWindow),
		maxPending: maxPending,
		notifyCh:   make(chan struct{}),
		commitFn:   commitFn,
	}
}

func (t *watermarkTracker) notifyLocked() {
	if t.notifyCh != nil {
		close(t.notifyCh)
	}
	t.notifyCh = make(chan struct{})
}

func (t *watermarkTracker) track(rec *kgo.Record) {
	_ = t.waitAndTrack(context.Background(), rec)
}

func (t *watermarkTracker) waitAndTrack(ctx context.Context, rec *kgo.Record) bool {
	if t == nil || rec == nil {
		return true
	}
	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	t.mu.Lock()
	for {
		pw, ok := t.partitions[tp]
		if !ok {
			pw = &partitionWindow{settled: make(map[int64]*kgo.Record)}
			t.partitions[tp] = pw
		}
		if n := len(pw.pending); n > 0 && pw.pending[n-1].Offset >= rec.Offset {
			for _, p := range pw.pending {
				if p.Offset == rec.Offset {
					t.mu.Unlock()
					return true
				}
			}
		}
		if t.maxPending <= 0 || len(pw.pending) < t.maxPending {
			pw.pending = append(pw.pending, rec)
			t.mu.Unlock()
			return true
		}
		if t.notifyCh == nil {
			t.notifyCh = make(chan struct{})
		}
		waitCh := t.notifyCh
		t.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return false
		}
		t.mu.Lock()
	}
}

func (t *watermarkTracker) untrack(rec *kgo.Record) {
	if t == nil || rec == nil {
		return
	}
	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	t.mu.Lock()
	defer t.mu.Unlock()
	pw, ok := t.partitions[tp]
	if !ok {
		return
	}
	for i := len(pw.pending) - 1; i >= 0; i-- {
		if pw.pending[i] == rec {
			delete(pw.settled, rec.Offset)
			pw.pending = append(pw.pending[:i], pw.pending[i+1:]...)
			t.notifyLocked()
			return
		}
	}
}

func (t *watermarkTracker) revoke(revoked map[string][]int32) {
	if t == nil {
		return
	}
	var detached []*partitionWindow
	t.mu.Lock()
	for topic, parts := range revoked {
		for _, p := range parts {
			tp := topicPartition{topic: topic, partition: p}
			if w := t.partitions[tp]; w != nil {
				if w.revoked != nil {
					close(w.revoked)
				}
				detached = append(detached, w)
			}
			delete(t.partitions, tp)
		}
	}
	t.notifyLocked()
	t.mu.Unlock()

	for _, pw := range detached {
		pw.commitMu.Lock()
		pw.isRevoked = true
		pw.commitMu.Unlock()
	}
}

func (t *watermarkTracker) settle(ctx context.Context, rec *kgo.Record) error {
	if t == nil || rec == nil {
		return nil
	}
	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	t.mu.Lock()
	pw, ok := t.partitions[tp]
	t.mu.Unlock()
	if !ok {
		return nil
	}

	pw.commitMu.Lock()
	defer pw.commitMu.Unlock()
	if pw.isRevoked {
		return nil
	}

	t.mu.Lock()
	if t.partitions[tp] != pw {
		t.mu.Unlock()
		return nil // partition was revoked while waiting
	}
	// Offsets can be redelivered after reassignment. Only the exact
	// polled record belonging to this window may advance its watermark.
	if !slices.Contains(pw.pending, rec) {
		t.mu.Unlock()
		return nil
	}
	pw.settled[rec.Offset] = rec
	var highRec *kgo.Record
	for _, p := range pw.pending {
		if _, done := pw.settled[p.Offset]; !done {
			break
		}
		highRec = p
	}
	t.mu.Unlock()

	if highRec == nil {
		return nil // earlier record(s) still unsettled; buffered until watermark advances
	}
	if pw.isRevoked {
		return nil
	}
	if err := t.commitFn(ctx, highRec); err != nil {
		// Keep the failed caller's gap open. Otherwise the next record's
		// Ack could advance over a timed-out settlement without its retry.
		// Other, out-of-order acknowledgements remain buffered.
		t.mu.Lock()
		if t.partitions[tp] == pw && pw.settled[rec.Offset] == rec {
			delete(pw.settled, rec.Offset)
		}
		t.mu.Unlock()
		return err
	}

	t.mu.Lock()
	if t.partitions[tp] == pw {
		cut := 0
		for cut < len(pw.pending) && pw.pending[cut].Offset <= highRec.Offset {
			delete(pw.settled, pw.pending[cut].Offset)
			cut++
		}
		if cut > 0 {
			pw.pending = pw.pending[cut:]
			t.notifyLocked()
		}
	}
	t.mu.Unlock()
	return nil
}

// kafkaDelivery settles a Kafka record exactly once. mu serializes settlement
// attempts and done is only set after every broker operation succeeded, so a
// failed Ack/Nack/DeadLetter can be retried (or settled differently) later.
// When tracker is non-nil, offset commits advance only along the contiguous
// settled watermark for the record's partition (at-least-once semantics).
type kafkaDelivery struct {
	cl              *kgo.Client
	tracker         *watermarkTracker
	rec             *kgo.Record
	dlqTopic        string
	hasGroup        bool
	maxRedeliveries int

	mu   sync.Mutex
	done bool
	// produced records that the requeue/DLQ copy already exists, so a retry
	// after a failed commit does not produce a duplicate.
	produced bool
}

// DeferredSettlement ties the handle to this particular group assignment.
func (d *kafkaDelivery) DeferredSettlement() (<-chan struct{}, bool) {
	t := d.tracker
	if !d.hasGroup || t == nil || d.rec == nil {
		return nil, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	pw := t.partitions[topicPartition{topic: d.rec.Topic, partition: d.rec.Partition}]
	if pw == nil || !slices.Contains(pw.pending, d.rec) {
		return nil, false
	}
	if pw.revoked == nil {
		pw.revoked = make(chan struct{})
	}
	return pw.revoked, true
}

func (d *kafkaDelivery) Ack(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if err := d.commitLocked(ctx, "Kafka CommitRecords failed"); err != nil {
		return err
	}
	d.done = true
	return nil
}

func (d *kafkaDelivery) commitLocked(ctx context.Context, msg string) error {
	if !d.hasGroup {
		return nil
	}
	var err error
	if d.tracker != nil {
		err = d.tracker.settle(ctx, d.rec)
	} else {
		err = d.cl.CommitRecords(ctx, d.rec)
	}
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, msg, err).
			WithRetryable(true)
	}
	return nil
}

func (d *kafkaDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if !opts.Requeue {
		if d.dlqTopic != "" && d.rec != nil && d.rec.Topic != d.dlqTopic {
			return d.deadLetterLocked(ctx, errors.New(errors.CodeAborted, "Kafka delivery nacked without requeue"))
		}
		if err := d.commitLocked(ctx, "Kafka Nack CommitRecords failed"); err != nil {
			return err
		}
		d.done = true
		return nil
	}
	count := 1
	hdrs := make([]kgo.RecordHeader, 0, len(d.rec.Headers)+1)
	for _, h := range d.rec.Headers {
		if h.Key == headerRedeliveryCount {
			if n, err := strconv.Atoi(string(h.Value)); err == nil && n >= 0 {
				count = n + 1
			}
			continue
		}
		hdrs = append(hdrs, kgo.RecordHeader{Key: h.Key, Value: slices.Clone(h.Value)})
	}
	maxRedeliveries := d.maxRedeliveries
	if maxRedeliveries <= 0 {
		maxRedeliveries = defaultMaxRedeliveries
	}
	if count > maxRedeliveries && !d.produced {
		// Bounded redelivery: a persistently failing record goes to the DLQ
		// instead of being re-produced forever.
		reason := errors.Newf(errors.CodeResourceExhausted, "Kafka redelivery limit %d exceeded", maxRedeliveries)
		if d.dlqTopic != "" && d.rec != nil && d.rec.Topic != d.dlqTopic {
			return d.deadLetterLocked(ctx, reason)
		}
		if err := d.commitLocked(ctx, "Kafka Nack CommitRecords failed"); err != nil {
			return err
		}
		d.done = true
		return nil
	}
	if opts.DelayMS > 0 && !d.produced {
		timer := time.NewTimer(time.Duration(opts.DelayMS) * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.From(ctx.Err())
		}
	}
	if !d.produced {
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
		d.produced = true
	}
	if err := d.commitLocked(ctx, "Kafka Nack CommitRecords failed"); err != nil {
		return err
	}
	d.done = true
	return nil
}

func (d *kafkaDelivery) Extend(context.Context, int64) error { return nil }

var _ message.DrainReleaser = (*kafkaDelivery)(nil)

func (d *kafkaDelivery) ReleaseOnDrain(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	d.tracker.untrack(d.rec)
	d.done = true
	return nil
}

func (d *kafkaDelivery) DeadLetter(ctx context.Context, reason error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deadLetterLocked(ctx, reason)
}

func (d *kafkaDelivery) deadLetterLocked(ctx context.Context, reason error) error {
	if d.done {
		return nil
	}
	if !d.produced {
		if d.dlqTopic == "" {
			return errors.New(errors.CodeFailedPrecondition, "Kafka DeadLetter requires a DLQ topic")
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
			return errors.Wrap(errors.CodeUnavailable, "Kafka DLQ produce failed", err).
				WithRetryable(true)
		}
		d.produced = true
	}
	if err := d.commitLocked(ctx, "Kafka CommitRecords after DLQ failed"); err != nil {
		return err
	}
	d.done = true
	return nil
}

// skipOversizedRecord retries until cancellation if a configured DLQ is unavailable.
// Oversized records are dead-lettered when a DLQ topic is configured
// (and the record is not itself on the DLQ topic, to avoid loops), and settled
// through the partition watermark tracker so an earlier in-flight record's
// offset is never skipped.
func skipOversizedRecord(ctx context.Context, cl *kgo.Client, tracker *watermarkTracker, rec *kgo.Record, hasGroup bool, dlqTopic string, opts Options) {
	logger := opts.logger()
	attrs := []any{
		"code", errors.CodeResourceExhausted.String(),
		"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset,
		"size", len(rec.Value), "limit", opts.MaxRecvMsgSize,
	}
	var dlqErr error
	if dlqTopic != "" && rec.Topic != dlqTopic {
		var retry fetchBackoff
		d := &kafkaDelivery{cl: cl, tracker: tracker, rec: rec, dlqTopic: dlqTopic, hasGroup: hasGroup}
		for {
			dlqCtx, cancel := context.WithTimeout(ctx, oversizedDLQTimeout)
			dlqErr = d.DeadLetter(dlqCtx, errors.Newf(errors.CodeResourceExhausted,
				"Kafka record size %d exceeds limit %d", len(rec.Value), opts.MaxRecvMsgSize))
			cancel()
			if dlqErr == nil {
				logger.Warn("argos/kafka: oversized record dead-lettered", append(attrs, "dlq_topic", dlqTopic)...)
				return
			}
			logger.Warn("argos/kafka: retaining oversized record after DLQ failure", append(attrs, "error", dlqErr)...)
			if !retry.wait(ctx) {
				return
			}
		}
	}
	var commitErr error
	if hasGroup {
		if tracker != nil {
			commitErr = tracker.settle(ctx, rec)
		} else {
			commitErr = cl.CommitRecords(ctx, rec)
		}
	}
	logger.Warn("argos/kafka: skipping oversized record",
		append(attrs, "dlq_error", dlqErr, "commit_error", commitErr)...)
}

func packetFromKafkaRecord(rec *kgo.Record, cl *kgo.Client, tracker *watermarkTracker, dlqTopic string, hasGroup bool, maxRedeliveries int) *transport.Packet {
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
			cl:              cl,
			tracker:         tracker,
			rec:             rec,
			dlqTopic:        dlqTopic,
			hasGroup:        hasGroup,
			maxRedeliveries: maxRedeliveries,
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
