// Package natstransport implements a NATS Core and JetStream ServerTransport and
// ClientTransport for Argos using github.com/nats-io/nats.go.
package natstransport

import (
	"context"
	"crypto/tls"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/transport"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	headerDLQReason        = "argos-dlq-reason"
	headerDLQOriginSubject = "argos-dlq-origin-subject"
	headerRedeliveryCount  = "argos-redelivery-count"
	headerReplyTo          = "ce-replyto"
)

// Options configures NATS ServerTransport and ClientTransport instances.
type Options struct {
	URL            string
	Conn           *nats.Conn
	Subject        string
	QueueGroup     string
	JetStream      bool
	StreamName     string
	DurableName    string
	FilterSubject  string
	DLQSubject     string
	MaxRecvMsgSize int
	AckWait        time.Duration
	TLSConfig      *tls.Config
	NATSOptions    []nats.Option
}

// Option customizes NATS transport behavior.
type Option func(*Options)

// WithURL sets the NATS server URL(s).
func WithURL(url string) Option {
	return func(o *Options) { o.URL = url }
}

// WithConn attaches an existing *nats.Conn (caller retains ownership).
func WithConn(nc *nats.Conn) Option {
	return func(o *Options) { o.Conn = nc }
}

// WithSubject sets the primary subscribe or publish subject.
func WithSubject(subject string) Option {
	return func(o *Options) { o.Subject = subject }
}

// WithQueueGroup sets the NATS queue group name for load-balanced consumption.
func WithQueueGroup(group string) Option {
	return func(o *Options) { o.QueueGroup = group }
}

// WithJetStream enables durable JetStream stream/consumer mode.
func WithJetStream(streamName, durableName string) Option {
	return func(o *Options) {
		o.JetStream = true
		if streamName != "" {
			o.StreamName = streamName
		}
		if durableName != "" {
			o.DurableName = durableName
		}
	}
}

// WithFilterSubject restricts a JetStream consumer to a sub-subject filter.
func WithFilterSubject(subject string) Option {
	return func(o *Options) { o.FilterSubject = subject }
}

// WithDLQSubject sets the dead-letter subject for failed deliveries.
func WithDLQSubject(subject string) Option {
	return func(o *Options) { o.DLQSubject = subject }
}

// WithMaxRecvMsgSize bounds accepted inbound NATS message payload bytes.
func WithMaxRecvMsgSize(n int) Option {
	return func(o *Options) { o.MaxRecvMsgSize = n }
}

// WithAckWait sets the JetStream consumer AckWait duration.
func WithAckWait(d time.Duration) Option {
	return func(o *Options) { o.AckWait = d }
}

// WithTLSConfig configures TLS for NATS dialers.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *Options) { o.TLSConfig = cfg }
}

// WithNATSOptions appends raw nats.Option hooks.
func WithNATSOptions(opts ...nats.Option) Option {
	return func(o *Options) { o.NATSOptions = append(o.NATSOptions, opts...) }
}

func defaultOptions(opts ...Option) Options {
	o := Options{
		MaxRecvMsgSize: transport.DefaultMaxRecvMsgSize,
		AckWait:        30 * time.Second,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.MaxRecvMsgSize <= 0 {
		o.MaxRecvMsgSize = transport.DefaultMaxRecvMsgSize
	}
	if o.AckWait <= 0 {
		o.AckWait = 30 * time.Second
	}
	if o.DLQSubject == "" && o.Subject != "" {
		base := strings.TrimSuffix(strings.TrimSuffix(o.Subject, ".>"), ".*")
		if base == "" || base == "*" || base == ">" {
			o.DLQSubject = "dlq.argos"
		} else {
			o.DLQSubject = "dlq." + base
		}
	}
	if o.DLQSubject == "" {
		o.DLQSubject = "dlq.argos"
	}
	return o
}

// ServerTransport receives messages over NATS Core or JetStream as PacketStreams.
type ServerTransport struct {
	opts    Options
	mu      sync.Mutex
	nc      *nats.Conn
	js      jetstream.JetStream
	ownConn bool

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

// NewServerTransport builds a NATS ServerTransport and connects immediately if URL is provided.
func NewServerTransport(opts ...Option) (*ServerTransport, error) {
	o := defaultOptions(opts...)
	st := &ServerTransport{
		opts:    o,
		stopped: make(chan struct{}),
	}
	if o.Conn != nil || o.URL != "" {
		if err := st.Start(context.Background()); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (s *ServerTransport) Start(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nc != nil {
		return nil
	}
	nc, own, err := connectNATS(s.opts)
	if err != nil {
		return err
	}
	s.nc = nc
	s.ownConn = own
	if s.opts.JetStream {
		js, err := jetstream.New(nc)
		if err != nil {
			if own {
				nc.Close()
				s.nc = nil
			}
			return errors.Wrap(errors.CodeUnavailable, "failed to create JetStream context", err)
		}
		s.js = js
	}
	return nil
}

func (s *ServerTransport) Ready(_ context.Context) error {
	s.mu.Lock()
	nc := s.nc
	s.mu.Unlock()
	if nc == nil || !nc.IsConnected() {
		return errors.New(errors.CodeUnavailable, "NATS ServerTransport not connected").
			WithRetryable(true)
	}
	return nil
}

func (s *ServerTransport) Addr() string {
	s.mu.Lock()
	nc := s.nc
	url := s.opts.URL
	s.mu.Unlock()
	if nc != nil {
		if u := nc.ConnectedUrl(); u != "" {
			return u
		}
	}
	return url
}

func (s *ServerTransport) Serve(context.Context, func(context.Context, transport.ByteStream)) error {
	return errors.New(errors.CodeUnimplemented, "natstransport is a native PacketStream transport")
}

// ServePackets binds a NATS Core or JetStream consumer PacketStream and forwards it to onPacketStream.
// Close(ctx) cancels acceptance of new broker messages while keeping the NATS connection open until
// onPacketStream returns so in-flight handlers can complete Delivery Ack/Nack/DeadLetter calls cleanly.
func (s *ServerTransport) ServePackets(ctx context.Context, onPacketStream func(context.Context, transport.PacketStream)) error {
	if err := s.Start(ctx); err != nil {
		return err
	}

	s.mu.Lock()
	nc := s.nc
	js := s.js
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
		if nc != nil {
			_ = nc.Flush()
		}
		s.mu.Lock()
		select {
		case <-s.stopped:
		default:
			close(s.stopped)
		}
		s.mu.Unlock()
	}()

	subj := opts.Subject
	if subj == "" {
		subj = ">"
	}

	pktCh := make(chan *transport.Packet)
	errCh := make(chan error, 1)

	if opts.JetStream {
		if err := s.serveJetStream(ctx, acceptCtx, nc, js, opts, subj, pktCh, errCh, onPacketStream); err != nil {
			return err
		}
		return nil
	}

	if err := s.serveCore(ctx, acceptCtx, nc, opts, subj, pktCh, errCh, onPacketStream); err != nil {
		return err
	}
	return nil
}

func (s *ServerTransport) serveCore(
	ctx context.Context,
	acceptCtx context.Context,
	nc *nats.Conn,
	opts Options,
	subj string,
	pktCh chan *transport.Packet,
	errCh chan error,
	onPacketStream func(context.Context, transport.PacketStream),
) error {
	rawCh := make(chan *nats.Msg, 64)
	var sub *nats.Subscription
	var err error
	if opts.QueueGroup != "" {
		sub, err = nc.ChanQueueSubscribe(subj, opts.QueueGroup, rawCh)
	} else {
		sub, err = nc.ChanSubscribe(subj, rawCh)
	}
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS subscribe failed", err)
	}
	if err := nc.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return errors.Wrap(errors.CodeUnavailable, "NATS flush after subscribe failed", err)
	}

	pumpDone := make(chan struct{})
	go func() {
		defer close(pktCh)
		defer close(pumpDone)
		defer func() { _ = sub.Unsubscribe() }()
		for {
			select {
			case <-acceptCtx.Done():
				return
			case msg, ok := <-rawCh:
				if !ok {
					return
				}
				if len(msg.Data) > opts.MaxRecvMsgSize {
					select {
					case errCh <- errors.Newf(errors.CodeResourceExhausted, "NATS message size %d exceeds limit %d", len(msg.Data), opts.MaxRecvMsgSize).WithDomain(errors.DomainProtocol):
					default:
					}
					return
				}
				pkt := packetFromNATSMsg(msg, opts.Subject, nil)
				pkt.Delivery = &coreDelivery{
					nc:         nc,
					dlqSubject: opts.DLQSubject,
					msg:        msg,
				}
				select {
				case pktCh <- pkt:
				case <-acceptCtx.Done():
					return
				}
			}
		}
	}()

	ps := &natsPacketStream{
		ctx:      ctx,
		nc:       nc,
		subject:  opts.Subject,
		isServer: true,
		head: transport.StreamHead{
			Scheme: "nats",
			Path:   subj,
		},
		pktCh: pktCh,
		errCh: errCh,
	}
	onPacketStream(ctx, ps)
	<-pumpDone
	return nil
}

func (s *ServerTransport) serveJetStream(
	ctx context.Context,
	acceptCtx context.Context,
	nc *nats.Conn,
	js jetstream.JetStream,
	opts Options,
	subj string,
	pktCh chan *transport.Packet,
	errCh chan error,
	onPacketStream func(context.Context, transport.PacketStream),
) error {
	streamName := opts.StreamName
	if streamName == "" {
		streamName = "ARGOS"
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subj},
	}); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream CreateOrUpdateStream failed", err)
	}

	consCfg := jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       opts.AckWait,
		FilterSubject: opts.FilterSubject,
	}
	if opts.DurableName != "" {
		consCfg.Durable = opts.DurableName
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, streamName, consCfg)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream CreateOrUpdateConsumer failed", err)
	}

	iter, err := cons.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Messages iterator failed", err)
	}

	pumpDone := make(chan struct{})
	go func() {
		defer close(pktCh)
		defer close(pumpDone)
		for {
			msg, err := iter.Next(jetstream.NextContext(acceptCtx))
			if err != nil {
				break
			}
			if len(msg.Data()) > opts.MaxRecvMsgSize {
				_ = msg.Term()
				select {
				case errCh <- errors.Newf(errors.CodeResourceExhausted, "JetStream message size %d exceeds limit %d", len(msg.Data()), opts.MaxRecvMsgSize).WithDomain(errors.DomainProtocol):
				default:
				}
				break
			}
			pkt := packetFromJSMsg(msg, opts.DLQSubject, nc, js)
			select {
			case pktCh <- pkt:
			case <-acceptCtx.Done():
				_ = msg.Nak()
				goto drainIter
			}
		}

	drainIter:
		// Immediately unsubscribe and return any already-buffered unaccepted messages via Nak()
		// so another consumer receives them without waiting for AckWait expiry.
		iter.Drain()
		for {
			msg, err := iter.Next()
			if err != nil {
				break
			}
			_ = msg.Nak()
		}
	}()

	ps := &natsPacketStream{
		ctx:      ctx,
		nc:       nc,
		js:       js,
		subject:  opts.Subject,
		isServer: true,
		head: transport.StreamHead{
			Scheme: "nats",
			Path:   subj,
		},
		pktCh: pktCh,
		errCh: errCh,
	}
	onPacketStream(ctx, ps)
	<-pumpDone
	return nil
}

// Close cancels acceptance of new messages without closing the underlying *nats.Conn.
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

// Stop stops acceptance, waits briefly for ServePackets to flush, and closes an owned *nats.Conn.
func (s *ServerTransport) Stop(ctx context.Context) error {
	_ = s.Close(ctx)
	s.mu.Lock()
	acceptStarted := s.acceptCancel != nil
	stopped := s.stopped
	nc := s.nc
	own := s.ownConn
	s.mu.Unlock()

	if acceptStarted {
		select {
		case <-stopped:
		case <-ctx.Done():
		}
	}
	if nc != nil && own {
		_ = nc.Flush()
		nc.Close()
		s.mu.Lock()
		s.nc = nil
		s.mu.Unlock()
	}
	return nil
}

// ClientTransport opens PacketStreams over NATS Core or JetStream.
type ClientTransport struct {
	opts    Options
	mu      sync.Mutex
	nc      *nats.Conn
	js      jetstream.JetStream
	ownConn bool
}

var (
	_ transport.ClientTransport = (*ClientTransport)(nil)
	_ plugin.Starter            = (*ClientTransport)(nil)
	_ plugin.ReadyChecker       = (*ClientTransport)(nil)
	_ plugin.Stopper            = (*ClientTransport)(nil)
)

// NewClientTransport creates a NATS ClientTransport and connects immediately if URL is provided.
func NewClientTransport(opts ...Option) (*ClientTransport, error) {
	o := defaultOptions(opts...)
	ct := &ClientTransport{opts: o}
	if o.Conn != nil || o.URL != "" {
		if err := ct.Start(context.Background()); err != nil {
			return nil, err
		}
	}
	return ct, nil
}

func (c *ClientTransport) Start(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc != nil {
		return nil
	}
	nc, own, err := connectNATS(c.opts)
	if err != nil {
		return err
	}
	c.nc = nc
	c.ownConn = own
	if c.opts.JetStream {
		js, err := jetstream.New(nc)
		if err != nil {
			if own {
				nc.Close()
				c.nc = nil
			}
			return errors.Wrap(errors.CodeUnavailable, "failed to create JetStream context", err)
		}
		c.js = js
	}
	return nil
}

func (c *ClientTransport) Ready(_ context.Context) error {
	c.mu.Lock()
	nc := c.nc
	c.mu.Unlock()
	if nc == nil || !nc.IsConnected() {
		return errors.New(errors.CodeUnavailable, "NATS ClientTransport not connected").
			WithRetryable(true)
	}
	return nil
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "natstransport is a native PacketStream transport")
}

// OpenPacketStream opens a PacketStream writing to head.Path (or target.Address) and optionally reading replies.
func (c *ClientTransport) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	nc := c.nc
	js := c.js
	opts := c.opts
	c.mu.Unlock()

	subj := head.Path
	if subj == "" {
		subj = target.Address
	}
	if subj == "" {
		subj = opts.Subject
	}

	replySubj := ""
	if head.Attrs != nil {
		replySubj = head.Attrs["mq.reply_to"]
	}
	if replySubj == "" && head.Headers != nil {
		replySubj = head.Headers.Get(headerReplyTo)
	}

	pktCh := make(chan *transport.Packet, 16)
	var unsub func()
	if replySubj != "" {
		rawCh := make(chan *nats.Msg, 16)
		sub, err := nc.ChanSubscribe(replySubj, rawCh)
		if err != nil {
			return nil, errors.Wrap(errors.CodeUnavailable, "NATS reply subscribe failed", err)
		}
		_ = nc.Flush()
		subCtx, subCancel := context.WithCancel(ctx)
		unsub = func() {
			subCancel()
			_ = sub.Unsubscribe()
		}
		go func() {
			defer close(pktCh)
			for {
				select {
				case <-subCtx.Done():
					return
				case msg, ok := <-rawCh:
					if !ok {
						return
					}
					pkt := packetFromNATSMsg(msg, replySubj, nil)
					pkt.Delivery = &coreDelivery{nc: nc, dlqSubject: opts.DLQSubject, msg: msg}
					select {
					case pktCh <- pkt:
					case <-subCtx.Done():
						return
					}
				}
			}
		}()
	} else {
		close(pktCh)
	}

	return &natsPacketStream{
		ctx:      ctx,
		nc:       nc,
		js:       js,
		subject:  subj,
		maxSend:  opts.MaxRecvMsgSize,
		head:     head.Clone(),
		pktCh:    pktCh,
		closeFun: unsub,
	}, nil
}

// Subscribe creates an explicit PacketStream consumer on subject/queueGroup (useful for split-channel reply consumers or DLQ inspection).
func (c *ClientTransport) Subscribe(ctx context.Context, subject, queueGroup string) (transport.PacketStream, error) {
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	nc := c.nc
	opts := c.opts
	c.mu.Unlock()

	rawCh := make(chan *nats.Msg, 64)
	var sub *nats.Subscription
	var err error
	if queueGroup != "" {
		sub, err = nc.ChanQueueSubscribe(subject, queueGroup, rawCh)
	} else {
		sub, err = nc.ChanSubscribe(subject, rawCh)
	}
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "NATS Subscribe failed", err)
	}
	if err := nc.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return nil, errors.Wrap(errors.CodeUnavailable, "NATS flush failed", err)
	}

	pktCh := make(chan *transport.Packet, 64)
	errCh := make(chan error, 1)
	subCtx, subCancel := context.WithCancel(ctx)
	go func() {
		defer close(pktCh)
		for {
			select {
			case <-subCtx.Done():
				return
			case msg, ok := <-rawCh:
				if !ok {
					return
				}
				if len(msg.Data) > opts.MaxRecvMsgSize {
					select {
					case errCh <- errors.Newf(errors.CodeResourceExhausted, "NATS message size %d exceeds limit %d", len(msg.Data), opts.MaxRecvMsgSize):
					default:
					}
					return
				}
				pkt := packetFromNATSMsg(msg, subject, nil)
				pkt.Delivery = &coreDelivery{nc: nc, dlqSubject: opts.DLQSubject, msg: msg}
				select {
				case pktCh <- pkt:
				case <-subCtx.Done():
					return
				}
			}
		}
	}()

	return &natsPacketStream{
		ctx:     ctx,
		nc:      nc,
		subject: subject,
		maxSend: opts.MaxRecvMsgSize,
		head: transport.StreamHead{
			Scheme: "nats",
			Path:   subject,
		},
		pktCh: pktCh,
		errCh: errCh,
		closeFun: func() {
			subCancel()
			_ = sub.Unsubscribe()
		},
	}, nil
}

func (c *ClientTransport) Close(_ context.Context) error {
	c.mu.Lock()
	nc := c.nc
	own := c.ownConn
	if own {
		c.nc = nil
	}
	c.mu.Unlock()
	if nc != nil && own {
		_ = nc.Flush()
		nc.Close()
	}
	return nil
}

func (c *ClientTransport) Stop(ctx context.Context) error {
	return c.Close(ctx)
}

// Descriptor exposes NATS transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:         plugin.Ref{Kind: plugin.KindTransport, Name: "nats"},
		Version:     "0.1.0",
		Description: "NATS Core and JetStream PacketStream transport",
		New: func(ctx context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			var opts []Option
			if cfg != nil {
				if u := cfg.String("url", ""); u != "" {
					opts = append(opts, WithURL(u))
				}
				if s := cfg.String("subject", ""); s != "" {
					opts = append(opts, WithSubject(s))
				}
				if q := cfg.String("queue_group", ""); q != "" {
					opts = append(opts, WithQueueGroup(q))
				}
				if cfg.Bool("jetstream", false) {
					opts = append(opts, WithJetStream(cfg.String("stream", ""), cfg.String("durable", "")))
				}
				if dlq := cfg.String("dlq_subject", ""); dlq != "" {
					opts = append(opts, WithDLQSubject(dlq))
				}
			}
			st := &ServerTransport{
				opts:    defaultOptions(opts...),
				stopped: make(chan struct{}),
			}
			return st, nil
		},
	}
}

type natsPacketStream struct {
	ctx      context.Context
	nc       *nats.Conn
	js       jetstream.JetStream
	subject  string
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

func (s *natsPacketStream) Context() context.Context { return s.ctx }
func (s *natsPacketStream) Head() transport.StreamHead { return s.head.Clone() }
func (s *natsPacketStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.head = head.Clone()
	s.mu.Unlock()
	return nil
}
func (s *natsPacketStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}
func (s *natsPacketStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *natsPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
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

func (s *natsPacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	if s.maxSend > 0 && pkt != nil && len(pkt.Payload) > s.maxSend {
		return errors.Newf(errors.CodeResourceExhausted, "NATS payload %d exceeds limit %d", len(pkt.Payload), s.maxSend).
			WithDomain(errors.DomainProtocol)
	}
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}
	subj := ""
	if s.isServer && pkt != nil {
		if pkt.Attrs != nil {
			subj = pkt.Attrs["mq.reply_to"]
		}
		if subj == "" && pkt.Headers != nil {
			subj = pkt.Headers.Get(headerReplyTo)
		}
	}
	if subj == "" && s.subject != "" && !s.isServer {
		subj = s.subject
	}
	if subj == "" && pkt != nil && pkt.Attrs != nil {
		subj = pkt.Attrs["mq.topic"]
	}
	if subj == "" {
		subj = s.subject
	}
	if subj == "" {
		subj = s.head.Path
	}
	if subj == "" {
		return errors.New(errors.CodeInvalidArgument, "missing NATS target subject")
	}

	msg := nats.NewMsg(subj)
	if pkt != nil {
		msg.Data = slices.Clone(pkt.Payload)
		if len(pkt.Headers) > 0 {
			msg.Header = make(nats.Header)
			for k, vals := range pkt.Headers {
				msg.Header[k] = slices.Clone(vals)
			}
		}
		if pkt.Attrs != nil {
			if rt := pkt.Attrs["mq.reply_to"]; rt != "" && (pkt.Attrs["mq.topic"] != "" && pkt.Attrs["mq.topic"] != subj) {
				// Reply subject only set when publishing requests expecting replies on NATS native Reply field if desired.
				_ = rt
			}
		}
	}

	if s.js != nil && (pkt == nil || pkt.Attrs["mq.reply_to"] == "" || pkt.Attrs["mq.reply_to"] != subj) {
		if _, err := s.js.PublishMsg(ctx, msg); err == nil {
			return nil
		} else if !stderrors.Is(err, nats.ErrNoResponders) && !strings.Contains(err.Error(), "no stream matches") {
			return errors.Wrap(errors.CodeUnavailable, "JetStream PublishMsg failed", err).
				WithRetryable(true)
		}
	}
	if err := s.nc.PublishMsg(msg); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS PublishMsg failed", err).
			WithRetryable(true)
	}
	if err := s.nc.Flush(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS Flush failed", err).
			WithRetryable(true)
	}
	return nil
}

func (s *natsPacketStream) CloseWrite() error { return nil }

func (s *natsPacketStream) Close() error {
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

type coreDelivery struct {
	nc         *nats.Conn
	dlqSubject string
	msg        *nats.Msg
	acked      atomic.Bool
}

func (d *coreDelivery) Ack(context.Context) error {
	d.acked.Store(true)
	return nil
}

func (d *coreDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	if !opts.Requeue || d.nc == nil || d.msg == nil {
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
	repub := nats.NewMsg(d.msg.Subject)
	repub.Data = slices.Clone(d.msg.Data)
	repub.Header = cloneNATSHeader(d.msg.Header)
	if repub.Header == nil {
		repub.Header = make(nats.Header)
	}
	repub.Header.Set(headerRedeliveryCount, "1")
	if err := d.nc.PublishMsg(repub); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS requeue publish failed", err)
	}
	return d.nc.Flush()
}

func (d *coreDelivery) Extend(context.Context, int64) error { return nil }

func (d *coreDelivery) DeadLetter(_ context.Context, reason error) error {
	if d.nc == nil || d.msg == nil {
		return nil
	}
	dlq := nats.NewMsg(d.dlqSubject)
	dlq.Data = slices.Clone(d.msg.Data)
	dlq.Header = cloneNATSHeader(d.msg.Header)
	if dlq.Header == nil {
		dlq.Header = make(nats.Header)
	}
	dlq.Header.Set(headerDLQOriginSubject, d.msg.Subject)
	if reason != nil {
		dlq.Header.Set(headerDLQReason, reason.Error())
	}
	if err := d.nc.PublishMsg(dlq); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS DLQ publish failed", err)
	}
	return d.nc.Flush()
}

type jsDelivery struct {
	nc         *nats.Conn
	js         jetstream.JetStream
	dlqSubject string
	msg        jetstream.Msg
	done       atomic.Bool
}

func (d *jsDelivery) Ack(ctx context.Context) error {
	if !d.done.CompareAndSwap(false, true) {
		return nil
	}
	if err := d.msg.DoubleAck(ctx); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Ack failed", err).
			WithRetryable(true)
	}
	return nil
}

func (d *jsDelivery) Nack(_ context.Context, opts message.NackOptions) error {
	if d.done.Load() {
		return nil
	}
	if !opts.Requeue {
		d.done.Store(true)
		if err := d.msg.Term(); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "JetStream Term failed", err)
		}
		return nil
	}
	if opts.DelayMS > 0 {
		if err := d.msg.NakWithDelay(time.Duration(opts.DelayMS) * time.Millisecond); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "JetStream NakWithDelay failed", err)
		}
		return nil
	}
	if err := d.msg.Nak(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Nak failed", err)
	}
	return nil
}

func (d *jsDelivery) Extend(context.Context, int64) error {
	if err := d.msg.InProgress(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream InProgress failed", err)
	}
	return nil
}

func (d *jsDelivery) DeadLetter(_ context.Context, reason error) error {
	if !d.done.CompareAndSwap(false, true) {
		return nil
	}
	dlq := nats.NewMsg(d.dlqSubject)
	dlq.Data = slices.Clone(d.msg.Data())
	dlq.Header = cloneNATSHeader(d.msg.Headers())
	if dlq.Header == nil {
		dlq.Header = make(nats.Header)
	}
	dlq.Header.Set(headerDLQOriginSubject, d.msg.Subject())
	if reason != nil {
		dlq.Header.Set(headerDLQReason, reason.Error())
	}
	if err := d.nc.PublishMsg(dlq); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream DLQ publish failed", err)
	}
	_ = d.nc.Flush()
	if err := d.msg.Term(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Term after DLQ failed", err)
	}
	return nil
}

func packetFromNATSMsg(msg *nats.Msg, defaultSubj string, dlv message.Delivery) *transport.Packet {
	hdrs := natsHeaderToMeta(msg.Header)
	subj := msg.Subject
	if subj == "" {
		subj = defaultSubj
	}
	attrs := map[string]string{
		"mq.topic": subj,
	}
	if msg.Reply != "" {
		attrs["mq.reply_to"] = msg.Reply
		if hdrs.Get(headerReplyTo) == "" {
			hdrs.Set(headerReplyTo, msg.Reply)
		}
	} else if rt := hdrs.Get(headerReplyTo); rt != "" {
		attrs["mq.reply_to"] = rt
	}
	return &transport.Packet{
		Headers:  hdrs,
		Attrs:    attrs,
		Payload:  slices.Clone(msg.Data),
		Delivery: dlv,
	}
}

func packetFromJSMsg(msg jetstream.Msg, dlqSubj string, nc *nats.Conn, js jetstream.JetStream) *transport.Packet {
	hdrs := natsHeaderToMeta(msg.Headers())
	attrs := map[string]string{
		"mq.topic": msg.Subject(),
	}
	if meta, err := msg.Metadata(); err == nil {
		attrs["mq.sequence"] = fmt.Sprintf("%d", meta.Sequence.Stream)
	}
	if rt := hdrs.Get(headerReplyTo); rt != "" {
		attrs["mq.reply_to"] = rt
	}
	return &transport.Packet{
		Headers: hdrs,
		Attrs:   attrs,
		Payload: slices.Clone(msg.Data()),
		Delivery: &jsDelivery{
			nc:         nc,
			js:         js,
			dlqSubject: dlqSubj,
			msg:        msg,
		},
	}
}

func natsHeaderToMeta(nh nats.Header) message.Metadata {
	out := make(message.Metadata)
	for k, vals := range nh {
		out[strings.ToLower(k)] = slices.Clone(vals)
	}
	return out
}

func cloneNATSHeader(nh nats.Header) nats.Header {
	if len(nh) == 0 {
		return nil
	}
	cp := make(nats.Header, len(nh))
	for k, vals := range nh {
		cp[k] = slices.Clone(vals)
	}
	return cp
}

func connectNATS(o Options) (*nats.Conn, bool, error) {
	if o.Conn != nil {
		return o.Conn, false, nil
	}
	url := o.URL
	if url == "" {
		url = nats.DefaultURL
	}
	nopts := append([]nats.Option(nil), o.NATSOptions...)
	if o.TLSConfig != nil {
		nopts = append(nopts, nats.Secure(o.TLSConfig))
	}
	nc, err := nats.Connect(url, nopts...)
	if err != nil {
		return nil, false, errors.Wrap(errors.CodeUnavailable, "failed to connect to NATS", err).
			WithRetryable(true)
	}
	_ = http.StatusOK
	return nc, true, nil
}
