// Package natstransport implements a NATS Core and JetStream ServerTransport and
// ClientTransport for Argos using github.com/nats-io/nats.go.
package natstransport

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
	MaxSendMsgSize int
	AckWait        time.Duration
	TLSConfig      *tls.Config
	NATSOptions    []nats.Option
	// MaxRedeliveries bounds redeliveries per message: core NATS
	// Nack(Requeue) republishes and JetStream broker redeliveries (Nak or
	// AckWait expiry, counted via NumDelivered). Once exceeded the message is
	// dead-lettered instead (JetStream without a DLQ subject: terminated).
	// Default 5.
	MaxRedeliveries int
	// AllowedReplyPrefixes restricts server-side reply_to destination subjects.
	// When empty, defaults to "_INBOX." plus "<Subject>.reply". Replies to
	// disallowed subjects are dropped with a warning log.
	AllowedReplyPrefixes []string
	// AllowStreamUpdate permits ServePackets to update an existing JetStream
	// stream when its configured subjects do not cover Options.Subject.
	// When false (default), an existing stream is validated without modification
	// and a subject mismatch returns CodeFailedPrecondition.
	AllowStreamUpdate bool
	// Logger receives operational warnings such as dropped oversized messages
	// (defaults to slog.Default()).
	Logger *slog.Logger
}

const defaultMaxRedeliveries = 5

// WithMaxRedeliveries bounds core NATS and JetStream redeliveries per message
// before the message is dead-lettered (default 5).
func WithMaxRedeliveries(n int) Option {
	return func(o *Options) { o.MaxRedeliveries = n }
}

// WithAllowedReplyPrefixes configures the subject prefixes a ServerTransport is
// allowed to publish reply_to responses to (pass "*" to permit any subject).
// Defaults to "_INBOX." plus "<Subject>.reply".
func WithAllowedReplyPrefixes(prefixes ...string) Option {
	return func(o *Options) {
		o.AllowedReplyPrefixes = append([]string(nil), prefixes...)
	}
}

// WithStreamUpdate controls whether an existing JetStream stream may be updated
// if its configured subjects do not cover Options.Subject (default false: validate only).
func WithStreamUpdate(allow bool) Option {
	return func(o *Options) { o.AllowStreamUpdate = allow }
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
	prefixes := []string{"_INBOX."}
	base := strings.TrimRight(o.Subject, ".*>")
	if base != "" {
		prefixes = append(prefixes, base+".reply")
	}
	return prefixes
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

// natsSubjectCovered reports whether at least one NATS subject pattern in streamSubjects
// covers want (including exact matches, single-token "*" and tail ">" wildcards).
func natsSubjectCovered(streamSubjects []string, want string) bool {
	for _, pat := range streamSubjects {
		if natsPatternCovers(pat, want) {
			return true
		}
	}
	return false
}

func natsPatternCovers(pattern, want string) bool {
	if pattern == want {
		return true
	}
	if pattern == "" || want == "" {
		return false
	}
	pToks := strings.Split(pattern, ".")
	wToks := strings.Split(want, ".")
	for i, pt := range pToks {
		if pt == ">" {
			return i == len(pToks)-1 && len(wToks) > i
		}
		if i >= len(wToks) {
			return false
		}
		if pt == "*" {
			if wToks[i] == ">" {
				return false
			}
			continue
		}
		if pt != wToks[i] {
			return false
		}
	}
	return len(pToks) == len(wToks)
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

// WithMaxSendMsgSize bounds outbound NATS message payload bytes (defaults to transport.DefaultMaxSendMsgSize).
func WithMaxSendMsgSize(n int) Option {
	return func(o *Options) { o.MaxSendMsgSize = n }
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
		MaxSendMsgSize: transport.DefaultMaxSendMsgSize,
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
	if o.MaxSendMsgSize <= 0 {
		o.MaxSendMsgSize = transport.DefaultMaxSendMsgSize
	}
	if o.AckWait <= 0 {
		o.AckWait = 30 * time.Second
	}
	if o.MaxRedeliveries <= 0 {
		o.MaxRedeliveries = defaultMaxRedeliveries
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
	serving      bool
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
	s.serving = true
	s.mu.Unlock()

	defer func() {
		acceptCancel()
		if nc != nil {
			_ = nc.Flush()
		}
		var closeNC *nats.Conn
		s.mu.Lock()
		s.serving = false
		if s.closed && s.ownConn && s.nc != nil {
			closeNC = s.nc
			s.nc = nil
		}
		select {
		case <-s.stopped:
		default:
			close(s.stopped)
		}
		s.mu.Unlock()
		if closeNC != nil {
			closeNC.Close()
		}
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
					// Core NATS has no ack/redelivery: drop the poison message and keep consuming.
					opts.logger().Warn("argos/nats: dropping oversized message",
						"code", errors.CodeResourceExhausted.String(), "subject", msg.Subject, "size", len(msg.Data), "limit", opts.MaxRecvMsgSize)
					continue
				}
				pkt := packetFromNATSMsg(msg, opts.Subject, nil)
				pkt.Delivery = &coreDelivery{
					nc:              nc,
					dlqSubject:      opts.DLQSubject,
					msg:             msg,
					maxRedeliveries: opts.MaxRedeliveries,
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
		ctx:                  ctx,
		nc:                   nc,
		subject:              opts.Subject,
		isServer:             true,
		allowedReplyPrefixes: opts.effectiveReplyPrefixes(),
		logger:               opts.logger(),
		maxSend:              opts.MaxSendMsgSize,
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
	if err := ensureJetStreamStream(ctx, js, streamName, subj, opts.AllowStreamUpdate); err != nil {
		return err
	}

	filterSubj := opts.FilterSubject
	if filterSubj == "" {
		filterSubj = subj
	}
	cons, err := ensureJetStreamConsumer(ctx, js, streamName, opts.DurableName, filterSubj, opts.AckWait, opts.AllowStreamUpdate)
	if err != nil {
		return err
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
				// Dead-letter (when configured) and terminate the poison message so
				// it is never redelivered, then keep consuming.
				dlqErr := settleOversizedJSMsg(msg, nc, opts)
				opts.logger().Warn("argos/nats: oversized JetStream message removed from stream",
					"code", errors.CodeResourceExhausted.String(), "subject", msg.Subject(),
					"size", len(msg.Data()), "limit", opts.MaxRecvMsgSize, "error", dlqErr)
				continue
			}
			pkt := packetFromJSMsg(msg, opts.DLQSubject, nc, js, opts.MaxRedeliveries)
			if n := numDelivered(msg); n > uint64(opts.MaxRedeliveries)+1 {
				// Redelivered by AckWait expiry beyond the budget (the handler
				// never settled it): dead-letter instead of dispatching again.
				err := pkt.Delivery.(*jsDelivery).DeadLetterExceeded(opts.MaxRedeliveries)
				opts.logger().Warn("argos/nats: JetStream redelivery limit exceeded",
					"code", errors.CodeResourceExhausted.String(), "subject", msg.Subject(),
					"num_delivered", n, "limit", opts.MaxRedeliveries, "error", err)
				continue
			}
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
		ctx:                  ctx,
		nc:                   nc,
		js:                   js,
		subject:              opts.Subject,
		isServer:             true,
		allowedReplyPrefixes: opts.effectiveReplyPrefixes(),
		logger:               opts.logger(),
		maxSend:              opts.MaxSendMsgSize,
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

// ensureJetStreamStream creates streamName if absent, or validates that an existing
// stream already covers subj without overwriting its configuration. Updating an
// existing stream's subjects requires AllowStreamUpdate (WithStreamUpdate(true)).
func ensureJetStreamStream(ctx context.Context, js jetstream.JetStream, streamName, subj string, allowUpdate bool) error {
	existing, err := js.Stream(ctx, streamName)
	if err != nil {
		if stderrors.Is(err, jetstream.ErrStreamNotFound) {
			if _, cerr := js.CreateStream(ctx, jetstream.StreamConfig{
				Name:     streamName,
				Subjects: []string{subj},
			}); cerr != nil {
				return errors.Wrap(errors.CodeUnavailable, "JetStream CreateStream failed", cerr)
			}
			return nil
		}
		return errors.Wrap(errors.CodeUnavailable, "JetStream Stream lookup failed", err)
	}

	cfg := existing.CachedInfo().Config
	if natsSubjectCovered(cfg.Subjects, subj) {
		return nil
	}
	if !allowUpdate {
		return errors.Newf(errors.CodeFailedPrecondition,
			"JetStream stream %q already exists with subjects %v which do not cover %q",
			streamName, cfg.Subjects, subj).
			WithDomain(errors.DomainFramework).
			WithRemediation("Use a subject covered by the existing stream, update the stream out-of-band, or pass natstransport.WithStreamUpdate(true).")
	}
	cfg.Subjects = append(slices.Clone(cfg.Subjects), subj)
	if _, uerr := js.UpdateStream(ctx, cfg); uerr != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream UpdateStream failed", uerr)
	}
	return nil
}

// ensureJetStreamConsumer creates a consumer with filterSubj when absent, or
// validates an existing durable consumer's FilterSubject without overwriting
// operator-tuned configuration unless allowUpdate is true.
func ensureJetStreamConsumer(
	ctx context.Context,
	js jetstream.JetStream,
	streamName, durableName, filterSubj string,
	ackWait time.Duration,
	allowUpdate bool,
) (jetstream.Consumer, error) {
	consCfg := jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		FilterSubject: filterSubj,
	}
	if durableName != "" {
		consCfg.Durable = durableName
		existing, err := js.Consumer(ctx, streamName, durableName)
		if err == nil {
			existingCfg := existing.CachedInfo().Config
			if existingCfg.FilterSubject == filterSubj {
				return existing, nil
			}
			if !allowUpdate {
				return nil, errors.Newf(errors.CodeFailedPrecondition,
					"JetStream durable consumer %q on stream %q already exists with filter_subject %q (expected %q)",
					durableName, streamName, existingCfg.FilterSubject, filterSubj).
					WithDomain(errors.DomainFramework).
					WithRemediation("Use a matching filter_subject/durable name, update the consumer out-of-band, or pass natstransport.WithStreamUpdate(true).")
			}
			existingCfg.FilterSubject = filterSubj
			if ackWait > 0 {
				existingCfg.AckWait = ackWait
			}
			cons, uerr := js.CreateOrUpdateConsumer(ctx, streamName, existingCfg)
			if uerr != nil {
				return nil, errors.Wrap(errors.CodeUnavailable, "JetStream CreateOrUpdateConsumer failed", uerr)
			}
			return cons, nil
		}
		if !stderrors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, errors.Wrap(errors.CodeUnavailable, "JetStream Consumer lookup failed", err)
		}
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, streamName, consCfg)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "JetStream CreateOrUpdateConsumer failed", err)
	}
	return cons, nil
}

// Close cancels acceptance of new messages and closes an owned *nats.Conn once
// ServePackets is not active (or immediately when used standalone).
func (s *ServerTransport) Close(_ context.Context) error {
	s.mu.Lock()
	s.closed = true
	cancel := s.acceptCancel
	var closeNC *nats.Conn
	if !s.serving && s.ownConn && s.nc != nil {
		closeNC = s.nc
		s.nc = nil
	}
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if closeNC != nil {
		_ = closeNC.Flush()
		closeNC.Close()
	}
	return nil
}

// Stop stops acceptance, waits briefly for ServePackets to flush, and closes an owned *nats.Conn.
func (s *ServerTransport) Stop(ctx context.Context) error {
	_ = s.Close(ctx)
	s.mu.Lock()
	acceptStarted := s.acceptCancel != nil
	stopped := s.stopped
	s.mu.Unlock()

	if acceptStarted {
		select {
		case <-stopped:
		case <-ctx.Done():
		}
	}
	s.mu.Lock()
	var closeNC *nats.Conn
	if s.ownConn && s.nc != nil {
		closeNC = s.nc
		s.nc = nil
	}
	s.mu.Unlock()
	if closeNC != nil {
		_ = closeNC.Flush()
		closeNC.Close()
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
					if len(msg.Data) > opts.MaxRecvMsgSize {
						opts.logger().Warn("argos/nats: dropping oversized reply message",
							"code", errors.CodeResourceExhausted.String(), "subject", msg.Subject, "size", len(msg.Data), "limit", opts.MaxRecvMsgSize)
						continue
					}
					pkt := packetFromNATSMsg(msg, replySubj, nil)
					pkt.Delivery = &coreDelivery{nc: nc, dlqSubject: opts.DLQSubject, msg: msg, maxRedeliveries: opts.MaxRedeliveries}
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

	inHead := head.Clone()
	if inHead.Scheme == "" {
		inHead.Scheme = "nats"
	}
	if inHead.Path == "" {
		inHead.Path = subj
	}
	return &natsPacketStream{
		ctx:      ctx,
		nc:       nc,
		js:       js,
		subject:  subj,
		maxSend:  opts.MaxSendMsgSize,
		head:     inHead,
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
					opts.logger().Warn("argos/nats: dropping oversized message",
						"code", errors.CodeResourceExhausted.String(), "subject", msg.Subject, "size", len(msg.Data), "limit", opts.MaxRecvMsgSize)
					continue
				}
				pkt := packetFromNATSMsg(msg, subject, nil)
				pkt.Delivery = &coreDelivery{nc: nc, dlqSubject: opts.DLQSubject, msg: msg, maxRedeliveries: opts.MaxRedeliveries}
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
		maxSend: opts.MaxSendMsgSize,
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

var natsConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"url": {
			"type": "string",
			"x-mutability": "static",
			"description": "NATS server URL(s)."
		},
		"subject": {
			"type": "string",
			"x-mutability": "static",
			"description": "Primary NATS subscribe or publish subject."
		},
		"queue_group": {
			"type": "string",
			"x-mutability": "static",
			"description": "NATS Core queue group name for load-balanced consumption."
		},
		"jetstream": {
			"type": "boolean",
			"default": false,
			"x-mutability": "static",
			"description": "Enable durable JetStream stream/consumer mode."
		},
		"stream": {
			"type": "string",
			"default": "ARGOS",
			"x-mutability": "static",
			"description": "JetStream stream name."
		},
		"durable": {
			"type": "string",
			"x-mutability": "static",
			"description": "JetStream durable consumer name."
		},
		"filter_subject": {
			"type": "string",
			"x-mutability": "static",
			"description": "JetStream consumer filter subject (defaults to subject)."
		},
		"dlq_subject": {
			"type": "string",
			"x-mutability": "static",
			"description": "Dead-letter subject for failed deliveries."
		},
		"ack_wait": {
			"type": "string",
			"default": "30s",
			"x-mutability": "static",
			"description": "JetStream consumer AckWait duration string (e.g. \"30s\")."
		},
		"max_recv_msg_size": {
			"type": "integer",
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum accepted inbound NATS message payload size in bytes."
		},
		"max_send_msg_size": {
			"type": "integer",
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum outbound NATS message payload size in bytes."
		},
		"max_redeliveries": {
			"type": "integer",
			"default": 5,
			"minimum": 0,
			"x-mutability": "static",
			"description": "Maximum redeliveries per message before dead-lettering."
		},
		"allowed_reply_prefixes": {
			"type": "array",
			"items": { "type": "string" },
			"x-mutability": "static",
			"description": "Permitted server-side reply_to destination subject prefixes."
		},
		"allow_stream_update": {
			"type": "boolean",
			"default": false,
			"x-mutability": "static",
			"description": "Allow updating existing JetStream stream/consumer configuration on mismatch."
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

// Descriptor exposes NATS transport registration metadata for plugin.Catalog.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindTransport, Name: "nats"},
		Version:      "0.1.0",
		Description:  "NATS Core and JetStream PacketStream transport",
		ConfigSchema: natsConfigSchema,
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
				if fs := cfg.String("filter_subject", ""); fs != "" {
					opts = append(opts, WithFilterSubject(fs))
				}
				if dlq := cfg.String("dlq_subject", ""); dlq != "" {
					opts = append(opts, WithDLQSubject(dlq))
				}
				if d, err := cfg.Duration("ack_wait", 0); err != nil {
					return nil, err
				} else if d > 0 {
					opts = append(opts, WithAckWait(d))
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
				if prefixes := stringList(cfg, "allowed_reply_prefixes"); len(prefixes) > 0 {
					opts = append(opts, WithAllowedReplyPrefixes(prefixes...))
				}
				if cfg.Bool("allow_stream_update", false) {
					opts = append(opts, WithStreamUpdate(true))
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
	ctx                  context.Context
	nc                   *nats.Conn
	js                   jetstream.JetStream
	subject              string
	isServer             bool
	allowedReplyPrefixes []string
	logger               *slog.Logger
	maxSend              int
	head                 transport.StreamHead
	respHead             transport.StreamHead
	trailers             message.Metadata
	pktCh                <-chan *transport.Packet
	errCh                <-chan error
	closeFun             func()
	mu                   sync.Mutex
	closed               bool
}

func (s *natsPacketStream) Context() context.Context { return s.ctx }

func (s *natsPacketStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *natsPacketStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.respHead = head.Clone()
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
	maxSend := s.maxSend
	if maxSend <= 0 {
		maxSend = transport.DefaultMaxSendMsgSize
	}
	if pkt != nil && len(pkt.Payload) > maxSend {
		return errors.Newf(errors.CodeResourceExhausted, "NATS payload %d exceeds limit %d", len(pkt.Payload), maxSend).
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
		if subj != "" && !isAllowedReplyTarget(subj, s.allowedReplyPrefixes) {
			logger := s.logger
			if logger == nil {
				logger = slog.Default()
			}
			logger.Warn("argos/nats: dropping reply to disallowed reply_to subject",
				"reply_to", subj, "allowed_prefixes", s.allowedReplyPrefixes)
			return nil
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
		subj = s.Head().Path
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
		if !s.isServer {
			rt := ""
			if pkt.Attrs != nil {
				rt = pkt.Attrs["mq.reply_to"]
			}
			if rt == "" && pkt.Headers != nil {
				rt = pkt.Headers.Get(headerReplyTo)
			}
			if rt != "" && subj != rt {
				msg.Reply = rt
			}
		}
	}

	if s.js != nil && (pkt == nil || pkt.Attrs["mq.reply_to"] == "" || pkt.Attrs["mq.reply_to"] != subj) {
		// Never silently downgrade a durable JetStream publish to fire-and-forget
		// core NATS: a missing stream or no responders is a real failure.
		if _, err := s.js.PublishMsg(ctx, msg); err != nil {
			code := errors.CodeUnavailable
			retryable := true
			if stderrors.Is(err, jetstream.ErrNoStreamResponse) || stderrors.Is(err, nats.ErrNoResponders) ||
				strings.Contains(err.Error(), "no stream matches") {
				code = errors.CodeFailedPrecondition
				retryable = false
			}
			return errors.Wrap(code, fmt.Sprintf("JetStream PublishMsg to %q failed", subj), err).
				WithRetryable(retryable)
		}
		return nil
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
	nc              *nats.Conn
	dlqSubject      string
	msg             *nats.Msg
	maxRedeliveries int
	// mu serializes settlement; done is set only once a settlement succeeded
	// (Ack, drop, successful requeue or dead-letter), after which further
	// settlement calls are no-ops so a message is never requeued or
	// dead-lettered twice.
	mu   sync.Mutex
	done bool
}

func (d *coreDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done = true
	return nil
}

// redeliveryCount returns the number of times this message was already requeued.
func redeliveryCount(h nats.Header) int {
	if h == nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(h.Get(headerRedeliveryCount)))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (d *coreDelivery) Nack(ctx context.Context, opts message.NackOptions) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if !opts.Requeue || d.nc == nil || d.msg == nil {
		d.done = true
		return nil
	}
	maxRedeliveries := d.maxRedeliveries
	if maxRedeliveries <= 0 {
		maxRedeliveries = defaultMaxRedeliveries
	}
	count := redeliveryCount(d.msg.Header) + 1
	if count > maxRedeliveries {
		// Bounded redelivery: a persistently failing message goes to the DLQ
		// instead of being republished forever.
		return d.deadLetterLocked(errors.Newf(errors.CodeResourceExhausted,
			"NATS redelivery limit %d exceeded", maxRedeliveries))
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
	repub.Header.Set(headerRedeliveryCount, strconv.Itoa(count))
	if err := d.nc.PublishMsg(repub); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS requeue publish failed", err).
			WithRetryable(true)
	}
	if err := d.nc.Flush(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS requeue flush failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

func (d *coreDelivery) Extend(context.Context, int64) error { return nil }

var _ message.DrainReleaser = (*coreDelivery)(nil)

func (d *coreDelivery) ReleaseOnDrain(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done || d.nc == nil || d.msg == nil {
		return nil
	}
	repub := nats.NewMsg(d.msg.Subject)
	repub.Data = slices.Clone(d.msg.Data)
	repub.Header = cloneNATSHeader(d.msg.Header)
	repub.Reply = d.msg.Reply
	if err := d.nc.PublishMsg(repub); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS ReleaseOnDrain publish failed", err).
			WithRetryable(true)
	}
	if err := d.nc.Flush(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS ReleaseOnDrain flush failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

func (d *coreDelivery) DeadLetter(_ context.Context, reason error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deadLetterLocked(reason)
}

func (d *coreDelivery) deadLetterLocked(reason error) error {
	if d.done || d.nc == nil || d.msg == nil {
		return nil
	}
	if d.dlqSubject == "" {
		return errors.New(errors.CodeFailedPrecondition, "NATS DeadLetter requires a DLQ subject")
	}
	if err := publishDLQ(d.nc, d.dlqSubject, d.msg.Subject, d.msg.Data, d.msg.Header, reason); err != nil {
		return err
	}
	d.done = true
	return nil
}

func publishDLQ(nc *nats.Conn, dlqSubject, origin string, data []byte, hdr nats.Header, reason error) error {
	dlq := nats.NewMsg(dlqSubject)
	dlq.Data = slices.Clone(data)
	dlq.Header = cloneNATSHeader(hdr)
	if dlq.Header == nil {
		dlq.Header = make(nats.Header)
	}
	dlq.Header.Set(headerDLQOriginSubject, origin)
	if reason != nil {
		dlq.Header.Set(headerDLQReason, reason.Error())
	}
	if err := nc.PublishMsg(dlq); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS DLQ publish failed", err).
			WithRetryable(true)
	}
	if err := nc.Flush(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "NATS DLQ flush failed", err).
			WithRetryable(true)
	}
	return nil
}

// jsDelivery settles a JetStream message exactly once. mu serializes settlement
// attempts and done is only set after the broker operation succeeded, so a
// failed Ack/Nack/DeadLetter can be retried (or settled differently) later.
type jsDelivery struct {
	nc         *nats.Conn
	js         jetstream.JetStream
	dlqSubject string
	msg        jetstream.Msg
	mu         sync.Mutex
	done       bool
	// dlqPublished records that a DLQ copy exists, so a retry after a failed
	// Term does not publish a duplicate dead letter.
	dlqPublished bool
	// maxRedeliveries bounds broker redeliveries; a Nack(Requeue) of a
	// message already delivered more than maxRedeliveries times dead-letters
	// it instead.
	maxRedeliveries int
}

// DeferredSettlement is supported by JetStream, not by Core NATS.
// Workers are responsible for sending InProgress via Extend before AckWait.
func (*jsDelivery) DeferredSettlement() (<-chan struct{}, bool) { return nil, true }

func (d *jsDelivery) Ack(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if err := d.msg.DoubleAck(ctx); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Ack failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

func (d *jsDelivery) Nack(_ context.Context, opts message.NackOptions) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if !opts.Requeue {
		if err := d.msg.Term(); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "JetStream Term failed", err)
		}
		d.done = true
		return nil
	}
	if limit := d.redeliveryLimit(); numDelivered(d.msg) > uint64(limit) {
		// Bounded redelivery: NumDelivered counts the first delivery, so
		// limit redeliveries have already happened.
		return d.exceededLimitLocked(limit)
	}
	if opts.DelayMS > 0 {
		if err := d.msg.NakWithDelay(time.Duration(opts.DelayMS) * time.Millisecond); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "JetStream NakWithDelay failed", err)
		}
		d.done = true
		return nil
	}
	if err := d.msg.Nak(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Nak failed", err)
	}
	d.done = true
	return nil
}

func (d *jsDelivery) Extend(context.Context, int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return errors.New(errors.CodeFailedPrecondition, "JetStream delivery already settled")
	}
	if err := d.msg.InProgress(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream InProgress failed", err)
	}
	return nil
}

var _ message.DrainReleaser = (*jsDelivery)(nil)

func (d *jsDelivery) ReleaseOnDrain(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	if err := d.msg.Nak(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream ReleaseOnDrain Nak failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

func (d *jsDelivery) DeadLetter(_ context.Context, reason error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deadLetterLocked(reason)
}

func (d *jsDelivery) deadLetterLocked(reason error) error {
	if d.done {
		return nil
	}
	if !d.dlqPublished {
		if d.dlqSubject == "" {
			return errors.New(errors.CodeFailedPrecondition, "JetStream DeadLetter requires a DLQ subject")
		}
		if err := publishDLQ(d.nc, d.dlqSubject, d.msg.Subject(), d.msg.Data(), d.msg.Headers(), reason); err != nil {
			return err
		}
		d.dlqPublished = true
	}
	if err := d.msg.Term(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Term after DLQ failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

func (d *jsDelivery) redeliveryLimit() int {
	if d.maxRedeliveries <= 0 {
		return defaultMaxRedeliveries
	}
	return d.maxRedeliveries
}

// exceededLimitLocked settles a message that exhausted its redelivery budget:
// it is dead-lettered when a DLQ subject is configured, otherwise terminated
// so it is not redelivered forever.
func (d *jsDelivery) exceededLimitLocked(limit int) error {
	reason := errors.Newf(errors.CodeResourceExhausted, "JetStream redelivery limit %d exceeded", limit)
	if d.dlqSubject != "" || d.dlqPublished {
		return d.deadLetterLocked(reason)
	}
	if err := d.msg.Term(); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "JetStream Term after redelivery limit failed", err).
			WithRetryable(true)
	}
	d.done = true
	return nil
}

// DeadLetterExceeded settles a message whose redelivery budget is exhausted
// (DLQ when configured, otherwise Term).
func (d *jsDelivery) DeadLetterExceeded(limit int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done {
		return nil
	}
	return d.exceededLimitLocked(limit)
}

// settleOversizedJSMsg dead-letters an oversized JetStream message (when a
// DLQ subject is configured and the message is not itself a dead letter, to
// avoid loops) and always terminates it so consumption can continue.
func settleOversizedJSMsg(msg jetstream.Msg, nc *nats.Conn, opts Options) error {
	var dlqErr error
	if opts.DLQSubject != "" && msg.Subject() != opts.DLQSubject {
		dlqErr = publishDLQ(nc, opts.DLQSubject, msg.Subject(), msg.Data(), msg.Headers(),
			errors.Newf(errors.CodeResourceExhausted, "message size %d exceeds limit %d", len(msg.Data()), opts.MaxRecvMsgSize))
	}
	if err := msg.Term(); err != nil {
		return stderrors.Join(dlqErr, err)
	}
	return dlqErr
}

// numDelivered reports how many times the broker delivered this message
// (1 on first delivery), or 0 when the metadata is unavailable.
func numDelivered(msg jetstream.Msg) uint64 {
	meta, err := msg.Metadata()
	if err != nil || meta == nil {
		return 0
	}
	return meta.NumDelivered
}

func packetFromJSMsg(msg jetstream.Msg, dlqSubj string, nc *nats.Conn, js jetstream.JetStream, maxRedeliveries int) *transport.Packet {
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
			nc:              nc,
			js:              js,
			dlqSubject:      dlqSubj,
			msg:             msg,
			maxRedeliveries: maxRedeliveries,
		},
	}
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
	return nc, true, nil
}
