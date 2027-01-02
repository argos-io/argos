// Package server implements the Argos Server dispatching negotiated ByteStreams and
// PacketStreams through symmetric interceptors and lossless graceful draining.
package server

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/core/transport"
)

// Option configures a Server.
type Option func(*Server)

// WithContracts provides a pre-populated contract.Registry.
func WithContracts(reg *contract.Registry) Option {
	return func(s *Server) {
		if reg != nil {
			s.contracts = reg
		}
	}
}

// WithTransports attaches ServerTransports to serve.
func WithTransports(trs ...transport.ServerTransport) Option {
	return func(s *Server) {
		for _, tr := range trs {
			if tr != nil {
				s.transports = append(s.transports, tr)
			}
		}
	}
}

// WithProtocols registers Protocols onto the Server's single-port Negotiator.
func WithProtocols(protos ...protocol.Protocol) Option {
	return func(s *Server) {
		for _, p := range protos {
			s.negotiator.Add(p)
		}
	}
}

// WithInterceptors appends symmetric Unary/Stream interceptors wrapped as FilterSpecs.
func WithInterceptors(ints ...pipeline.Interceptor) Option {
	return func(s *Server) {
		for _, ic := range ints {
			if ic == nil {
				continue
			}
			s.localSpecs = append(s.localSpecs, pipeline.FilterSpec{
				Name:        fmt.Sprintf("inline-%d", len(s.localSpecs)),
				Priority:    pipeline.PriorityBusiness,
				Stages:      []pipeline.Stage{pipeline.StageServer},
				Interceptor: ic,
			})
		}
	}
}

// WithFilters attaches FilterSpecs evaluated for inbound Server requests and streams.
func WithFilters(specs ...pipeline.FilterSpec) Option {
	return func(s *Server) {
		for _, sp := range specs {
			if len(sp.Stages) == 0 {
				sp.Stages = []pipeline.Stage{pipeline.StageServer}
			}
			s.localSpecs = append(s.localSpecs, sp.Clone())
		}
	}
}

// WithFilterChain supplies an external atomic FilterChain owned by this Server.
func WithFilterChain(chain *pipeline.FilterChain) Option {
	return func(s *Server) {
		if chain != nil {
			s.filterChain = chain
		}
	}
}

// WithPacketFilters attaches optional low-level PacketFilterSpecs applied before decode / after encode.
func WithPacketFilters(specs ...transport.PacketFilterSpec) Option {
	return func(s *Server) {
		for _, sp := range specs {
			s.localPacketSpecs = append(s.localPacketSpecs, sp.Clone())
		}
	}
}

// WithPacketFilterChain supplies an external atomic PacketFilterChain owned by this Server.
func WithPacketFilterChain(chain *transport.PacketFilterChain) Option {
	return func(s *Server) {
		if chain != nil {
			s.packetFilters = chain
		}
	}
}

// DefaultHandshakeTimeout bounds protocol peek, negotiation and Handshaker
// exchange for each accepted stream.
const DefaultHandshakeTimeout = 10 * time.Second

// WithHandshakeTimeout bounds the time an accepted stream may spend in protocol
// peek, negotiation and Handshaker exchange before it is force-closed. d <= 0
// disables the bound. Streams whose Close is a no-op (e.g. stdio) are unaffected.
func WithHandshakeTimeout(d time.Duration) Option {
	return func(s *Server) {
		s.handshakeTimeout = d
	}
}

// DefaultMaxConcurrentRequestsPerConn bounds concurrently executing unary
// requests on one multiplexed connection.
const DefaultMaxConcurrentRequestsPerConn = 1024

// WithMaxConcurrentRequestsPerConn bounds concurrently executing unary requests
// per connection. On a plain PacketStream a limit of 1 serializes admitted
// Unary/OneWay handler chains in read order, not detached work or error paths.
// This does not order different streams, connections or mux requests.
// Plain connections pause reads. Multiplexed transports may
// reject new work with RESOURCE_EXHAUSTED to keep existing streams moving.
// n <= 0 disables the bound.
func WithMaxConcurrentRequestsPerConn(n int) Option {
	return func(s *Server) {
		s.maxConnConcurrency = n
	}
}

// WithExposeInternalErrors controls whether UNKNOWN / INTERNAL / DATA_LOSS
// error messages, Detail.Debug payloads and causes are sent to remote callers
// verbatim. Default false: they are replaced by errors.PublicMessage and the
// original is logged. Enable only in development.
func WithExposeInternalErrors(expose bool) Option {
	return func(s *Server) {
		s.exposeInternal = expose
	}
}

// WithLogger sets the Server logger.
func WithLogger(logger *slog.Logger) Option {
	return func(s *Server) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithTelemetry sets the Server telemetry provider.
func WithTelemetry(tp telemetry.Provider) Option {
	return func(s *Server) {
		if tp != nil {
			s.telemetry = tp
			if tp.Logger() != nil {
				s.logger = tp.Logger()
			}
		}
	}
}

// Server accepts streams from one or more transports, negotiates protocols, and executes handlers.
type Server struct {
	contracts        *contract.Registry
	negotiator       *protocol.Negotiator
	transports       []transport.ServerTransport
	filterChain      *pipeline.FilterChain
	packetFilters    *transport.PacketFilterChain
	localSpecs       []pipeline.FilterSpec
	localPacketSpecs []transport.PacketFilterSpec
	telemetry        telemetry.Provider
	logger           *slog.Logger

	mu             sync.RWMutex
	unaryHandlers  map[string]pipeline.Handler
	streamHandlers map[string]pipeline.StreamHandler

	admitMu  sync.Mutex // serializes in-flight admission with the draining flip and Serve state
	serving  bool
	draining atomic.Bool
	inFlight sync.WaitGroup
	serveWg  sync.WaitGroup

	handshakeTimeout   time.Duration
	maxConnConcurrency int
	exposeInternal     bool
	deferred           *DeferredDeliveryOptions
	pendingDeliveries  atomic.Int64

	// baseCtx is the Server-owned parent of every connection context; it is
	// cancelled when connections are force-closed (Drain completion/deadline
	// or Serve ctx cancellation).
	baseCtx    context.Context
	baseCancel context.CancelFunc
	connMu     sync.Mutex
	conns      map[*connToken]struct{}
	connsShut  bool
}

// connToken tracks one live accepted stream for forced closure.
type connToken struct {
	close func() error
}

// New constructs an isolated Server instance.
func New(opts ...Option) *Server {
	s := &Server{
		contracts:          contract.NewRegistry(),
		negotiator:         protocol.NewNegotiator(),
		filterChain:        pipeline.NewFilterChain(),
		packetFilters:      transport.NewPacketFilterChain(),
		telemetry:          telemetry.NoopProvider(nil),
		logger:             slog.Default(),
		unaryHandlers:      make(map[string]pipeline.Handler),
		streamHandlers:     make(map[string]pipeline.StreamHandler),
		handshakeTimeout:   DefaultHandshakeTimeout,
		maxConnConcurrency: DefaultMaxConcurrentRequestsPerConn,
		conns:              make(map[*connToken]struct{}),
	}
	s.baseCtx, s.baseCancel = context.WithCancel(context.Background())
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if len(s.localSpecs) > 0 {
		sort.SliceStable(s.localSpecs, func(i, j int) bool { return s.localSpecs[i].Priority < s.localSpecs[j].Priority })
		s.filterChain.Append(s.localSpecs...)
	}
	if len(s.localPacketSpecs) > 0 {
		sort.SliceStable(s.localPacketSpecs, func(i, j int) bool { return s.localPacketSpecs[i].Priority < s.localPacketSpecs[j].Priority })
		s.packetFilters.Append(s.localPacketSpecs...)
	}
	return s
}

// Contracts returns the Server's contract Registry (OperationLookup).
func (s *Server) Contracts() *contract.Registry { return s.contracts }

// Negotiator returns the Server's protocol Negotiator.
func (s *Server) Negotiator() *protocol.Negotiator { return s.negotiator }

// FilterChain returns the Server's atomic FilterChain.
func (s *Server) FilterChain() *pipeline.FilterChain { return s.filterChain }

// LocalFilters returns a copy of Filters registered directly via Server options.
func (s *Server) LocalFilters() []pipeline.FilterSpec {
	out := make([]pipeline.FilterSpec, len(s.localSpecs))
	for i, sp := range s.localSpecs {
		out[i] = sp.Clone()
	}
	return out
}

// PacketFilterChain returns the Server's optional low-level PacketFilterChain.
func (s *Server) PacketFilterChain() *transport.PacketFilterChain { return s.packetFilters }

// LocalPacketFilters returns a copy of PacketFilters registered directly via Server options.
func (s *Server) LocalPacketFilters() []transport.PacketFilterSpec {
	out := make([]transport.PacketFilterSpec, len(s.localPacketSpecs))
	for i, sp := range s.localPacketSpecs {
		out[i] = sp.Clone()
	}
	return out
}

// RegisterTypedUnary registers a zero-reflection strongly-typed Unary or OneWay handler.
func RegisterTypedUnary[Req, Resp any](s *Server, op *contract.Operation, fn func(context.Context, *Req) (*Resp, error)) error {
	if s == nil {
		return errors.New(errors.CodeInvalidArgument, "server cannot be nil")
	}
	if op == nil {
		return errors.New(errors.CodeInvalidArgument, "operation cannot be nil")
	}
	if fn == nil {
		return errors.New(errors.CodeInvalidArgument, "handler function cannot be nil")
	}
	opCopy := op.Clone()
	if opCopy.Pattern == "" {
		opCopy.Pattern = contract.PatternUnary
	}
	spec := &contract.OperationSpec{
		Operation:   opCopy,
		NewRequest:  func() any { return new(Req) },
		NewResponse: func() any { return new(Resp) },
	}
	handler := func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
		var typedReq *Req
		switch v := env.Body.(type) {
		case *Req:
			typedReq = v
		case Req:
			typedReq = &v
		case nil:
			typedReq = new(Req)
		default:
			return nil, errors.Newf(errors.CodeInvalidArgument, "unexpected request body type %T for %s", env.Body, opCopy.FullMethod())
		}
		resp, err := fn(ctx, typedReq)
		if err != nil {
			return nil, err
		}
		return &message.Envelope{
			Service: opCopy.Service,
			Method:  opCopy.Name,
			Pattern: env.Pattern,
			Meta:    make(message.Metadata),
			Body:    resp,
		}, nil
	}
	return s.RegisterUnary(spec, handler)
}

// RegisterUnary registers an untyped or dynamic Unary/OneWay handler and its OperationSpec.
func (s *Server) RegisterUnary(spec *contract.OperationSpec, h pipeline.Handler) error {
	if spec == nil || spec.Operation == nil || h == nil {
		return errors.New(errors.CodeInvalidArgument, "RegisterUnary requires non-nil spec and handler")
	}
	if err := s.contracts.Register(spec); err != nil {
		return registerError("failed to register unary contract", err)
	}
	s.mu.Lock()
	s.unaryHandlers[spec.Operation.FullMethod()] = h
	s.mu.Unlock()
	return nil
}

// RegisterStream registers a streaming handler and its OperationSpec.
func (s *Server) RegisterStream(spec *contract.OperationSpec, h pipeline.StreamHandler) error {
	if spec == nil || spec.Operation == nil || h == nil {
		return errors.New(errors.CodeInvalidArgument, "RegisterStream requires non-nil spec and handler")
	}
	if err := s.contracts.Register(spec); err != nil {
		return registerError("failed to register stream contract", err)
	}
	s.mu.Lock()
	s.streamHandlers[spec.Operation.FullMethod()] = h
	s.mu.Unlock()
	return nil
}

// Unregister removes the handler and contract registration for service/method.
// It returns true if a handler or contract entry was removed.
func (s *Server) Unregister(service, method string) bool {
	if s == nil {
		return false
	}
	key := strings.Trim(strings.TrimSpace(service), "/") + "/" + strings.Trim(strings.TrimSpace(method), "/")
	s.mu.Lock()
	_, hasU := s.unaryHandlers[key]
	if hasU {
		delete(s.unaryHandlers, key)
	}
	_, hasS := s.streamHandlers[key]
	if hasS {
		delete(s.streamHandlers, key)
	}
	s.mu.Unlock()
	removedContract := s.contracts.Unregister(service, method)
	return hasU || hasS || removedContract
}

// Serve runs all configured ServerTransports until ctx cancels or transports stop.
// If any transport fails, the remaining transports are cancelled and the first
// error is returned. When ctx is cancelled or a transport fails, every live
// connection is cancelled and force-closed and the Server cannot Serve again.
func (s *Server) Serve(ctx context.Context) error {
	if o := s.deferred; o != nil && (o.MaxPending <= 0 || o.MaxWait <= 0 || o.SettleTimeout <= 0) {
		return errors.New(errors.CodeInvalidArgument, "deferred delivery requires positive MaxPending, MaxWait and SettleTimeout")
	}
	s.admitMu.Lock()
	if s.draining.Load() {
		s.admitMu.Unlock()
		return errors.New(errors.CodeFailedPrecondition, "server is draining; Serve refused")
	}
	if s.serving {
		s.admitMu.Unlock()
		return errors.New(errors.CodeFailedPrecondition, "server is already serving; concurrent Serve refused")
	}
	s.connMu.Lock()
	shut := s.connsShut
	s.connMu.Unlock()
	if shut {
		s.admitMu.Unlock()
		return errors.New(errors.CodeFailedPrecondition, "server is shut down; Serve refused")
	}
	if len(s.transports) == 0 {
		s.admitMu.Unlock()
		return nil
	}
	s.serving = true
	s.serveWg.Add(2 * len(s.transports))
	s.admitMu.Unlock()
	defer func() {
		s.admitMu.Lock()
		s.serving = false
		s.admitMu.Unlock()
	}()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopForce := context.AfterFunc(ctx, s.forceCloseConns)
	defer stopForce()

	var (
		errOnce  sync.Once
		firstErr error
	)
	report := func(err error) {
		if err == nil || errors.CodeOf(err) == errors.CodeUnimplemented || stderrors.Is(err, context.Canceled) {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}
	for _, tr := range s.transports {
		t := tr
		go func() {
			defer s.serveWg.Done()
			if mux, ok := t.(transport.MultiplexedServer); ok {
				report(mux.ServeWithLimit(ctx, s.handleByteStream, s.maxConnConcurrency))
				return
			}
			report(t.Serve(ctx, s.handleByteStream))
		}()
		go func() {
			defer s.serveWg.Done()
			report(t.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
				s.handlePacketStreamEntry(sCtx, ps)
			}))
		}()
	}

	s.serveWg.Wait()
	return firstErr
}

// admit registers one in-flight operation unless the server is draining.
// Admission and the draining flip share admitMu so inFlight.Add never races
// Drain's inFlight.Wait.
func (s *Server) admit() bool {
	s.admitMu.Lock()
	defer s.admitMu.Unlock()
	if s.draining.Load() {
		return false
	}
	s.inFlight.Add(1)
	return true
}

var errDrainingSentinel = stderrors.New("server is draining")

func errDraining() error {
	return errors.Wrap(errors.CodeUnavailable, "server is draining", errDrainingSentinel).
		WithDomain(errors.DomainFramework).
		WithRetryable(true)
}

// Drain marks the server as draining, closes all ServerTransports to stop new accepts,
// and waits for all in-flight operations to finish. Once in-flight work is done
// (or ctx expires) every remaining connection — idle keep-alive, long-lived TCP,
// abandoned streams — is cancelled and force-closed so Drain always terminates.
func (s *Server) Drain(ctx context.Context) error {
	s.admitMu.Lock()
	s.draining.Store(true)
	s.admitMu.Unlock()
	var pending []transport.ServerTransport
	var closeErr error
	record := func(err error) {
		if err != nil && closeErr == nil {
			closeErr = errors.From(err)
		}
	}
	for _, tr := range s.transports {
		if listener, ok := tr.(transport.AcceptStopper); ok {
			record(listener.StopAccept(ctx))
			pending = append(pending, tr)
		} else {
			record(tr.Close(ctx))
		}
	}

	inFlightDone := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		close(inFlightDone)
	}()
	select {
	case <-inFlightDone:
	case <-ctx.Done():
		s.forceCloseConns()
		for _, tr := range pending {
			_ = tr.Close(ctx)
		}
		return errors.Wrap(errors.CodeDeadlineExceeded, "server drain timed out with in-flight work remaining", ctx.Err())
	}

	// No new work can be admitted; the remaining connections are idle.
	s.forceCloseConns()
	for _, tr := range pending {
		record(tr.Close(ctx))
	}
	serveDone := make(chan struct{})
	go func() {
		s.serveWg.Wait()
		close(serveDone)
	}()
	select {
	case <-serveDone:
		return closeErr
	case <-ctx.Done():
		return errors.Wrap(errors.CodeDeadlineExceeded, "server drain timed out waiting for transports to stop", ctx.Err())
	}
}

// forceCloseConns cancels every connection context and closes every tracked
// stream. Subsequently accepted streams are closed immediately.
func (s *Server) forceCloseConns() {
	s.connMu.Lock()
	s.connsShut = true
	toks := make([]*connToken, 0, len(s.conns))
	for t := range s.conns {
		toks = append(toks, t)
	}
	clear(s.conns)
	s.connMu.Unlock()
	s.baseCancel()
	for _, t := range toks {
		_ = t.close()
	}
}

// trackConn registers a live stream. It returns ok=false (and the caller must
// close the stream) once connections have been force-closed.
func (s *Server) trackConn(closeFn func() error) (untrack func(), ok bool) {
	tok := &connToken{close: closeFn}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.connsShut {
		return nil, false
	}
	s.conns[tok] = struct{}{}
	return func() {
		s.connMu.Lock()
		delete(s.conns, tok)
		s.connMu.Unlock()
	}, true
}

// connContext derives a connection ctx cancelled by either the transport ctx or
// the Server-owned base ctx.
func (s *Server) connContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(s.baseCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// handshakeGuard force-closes the stream if peek/negotiation/handshake does not
// complete within handshakeTimeout. The returned func stops the guard and
// reports whether the handshake finished in time.
func (s *Server) handshakeGuard(closeFn func() error) func() bool {
	if s.handshakeTimeout <= 0 {
		return func() bool { return true }
	}
	t := time.AfterFunc(s.handshakeTimeout, func() { _ = closeFn() })
	return t.Stop
}

func (s *Server) handleByteStream(ctx context.Context, bs transport.ByteStream) {
	if bs == nil {
		return
	}
	defer bs.Close()
	untrack, ok := s.trackConn(bs.Close)
	if !ok {
		return
	}
	defer untrack()
	ctx, cancel := s.connContext(ctx)
	defer cancel()
	handshakeDone := s.handshakeGuard(bs.Close)

	proto, peekedBS, err := s.negotiator.MatchByteStream(bs, 64)
	if err != nil {
		if handshakeDone() {
			_ = bs.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{"http.status": "501"}})
		}
		return
	}
	var framer transport.Framer
	if hfp, ok := proto.(protocol.HeadFramerProvider); ok {
		framer = hfp.NewFramerForHead(peekedBS.Head())
	} else {
		framer = proto.NewFramer()
	}
	if framer == nil {
		handshakeDone()
		return
	}
	reg := proto.CodecRegistry()
	ps := transport.Frame(peekedBS, framer, reg.EffectiveMaxRecvSize(), reg.EffectiveMaxSendSize())
	s.servePacketStream(ctx, proto, ps, handshakeDone)
}

func (s *Server) handlePacketStreamEntry(ctx context.Context, ps transport.PacketStream) {
	if ps == nil {
		return
	}
	defer ps.Close()
	untrack, ok := s.trackConn(ps.Close)
	if !ok {
		return
	}
	defer untrack()
	ctx, cancel := s.connContext(ctx)
	defer cancel()
	handshakeDone := s.handshakeGuard(ps.Close)

	proto, err := s.negotiator.MatchPacketStream(ps)
	if err != nil {
		handshakeDone()
		return
	}
	s.servePacketStream(ctx, proto, ps, handshakeDone)
}

type lockedWritePacketStream struct {
	transport.PacketStream
	mu *sync.Mutex
}

func (s *lockedWritePacketStream) WriteHead(ctx context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteHead(ctx, head)
}

func (s *lockedWritePacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WritePacket(ctx, pkt)
}

func (s *lockedWritePacketStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteTrailers(trailers)
}

func (s *lockedWritePacketStream) CloseWrite() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.CloseWrite()
}

func (s *Server) servePacketStream(ctx context.Context, proto protocol.Protocol, ps transport.PacketStream, handshakeDone func() bool) {
	headPeer, headLocal := headAddrs(ps.Head())
	reg := proto.CodecRegistry()
	ps = s.packetFilters.WrapPacketStream(ps, proto.Name(), headPeer, headLocal)
	ps = transport.LimitSend(ps, reg.EffectiveMaxSendSize())
	ps = transport.LimitRecv(ps, reg.EffectiveMaxRecvSize())
	connCtx := transport.WithStreamHead(ctx, ps.Head())

	var writeMu sync.Mutex
	ctrlStream := &lockedWritePacketStream{PacketStream: ps, mu: &writeMu}

	var session message.SessionView
	if hs := proto.Handshaker(); hs != nil {
		hsCtx, hsCancel := connCtx, context.CancelFunc(func() {})
		if s.handshakeTimeout > 0 {
			hsCtx, hsCancel = context.WithTimeout(connCtx, s.handshakeTimeout)
		}
		var err error
		session, err = hs.ServerHandshake(hsCtx, ctrlStream)
		hsCancel()
		if err != nil {
			handshakeDone()
			return
		}
	}
	if !handshakeDone() {
		return
	}

	// Handler ctx: cancelled when the connection breaks (a read error other
	// than a clean io.EOF half-close). Keep connCtx separate so read-error
	// responses written after cancelHandlers() are NOT dropped by ctx.Err().
	ctx, cancelHandlers := context.WithCancel(connCtx)
	defer cancelHandlers()

	var connWg sync.WaitGroup
	var connSem chan struct{}
	if s.maxConnConcurrency > 0 {
		connSem = make(chan struct{}, s.maxConnConcurrency)
	}
	var closeSessionOnce sync.Once
	closeSession := func(err error) {
		if session == nil {
			return
		}
		if sc, ok := proto.(protocol.SessionCloser); ok {
			closeSessionOnce.Do(func() {
				sc.CloseSession(session, err)
			})
		}
	}

	var headWritten bool
	// LIFO defer order: closeSession runs FIRST to unblock handlers awaiting bidirectional
	// session calls, then connWg.Wait waits for those handlers to finish.
	defer connWg.Wait()
	defer closeSession(nil)

	dispatchError := func(errCtx context.Context, info pipeline.CallInfo, reqEnv *message.Envelope, reqSpec *contract.OperationSpec, rawErr error, cid string, reg *codec.Registry) {
		term := func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, rawErr
		}
		wrapped := s.filterChain.WrapUnary(info, term)
		respEnv, outErr := s.callUnary(errCtx, wrapped, reqEnv, info)
		if outErr == nil && respEnv == nil {
			outErr = rawErr
		}
		if reqEnv != nil {
			if td, ok := reqEnv.Delivery.(*trackedDelivery); ok {
				if rawErr != nil && stderrors.Is(rawErr, errDrainingSentinel) {
					if !s.releaseDeliveryOnDrain(errCtx, td) {
						s.autoSettleDelivery(errCtx, td, outErr)
					}
				} else {
					s.autoSettleDelivery(errCtx, td, outErr)
				}
			}
		}
		if cid != "" {
			if respEnv == nil {
				respEnv = &message.Envelope{Meta: make(message.Metadata)}
			} else if respEnv.Meta == nil {
				respEnv.Meta = make(message.Metadata)
			}
			if respEnv.Meta.Get(peer.HeaderCorrelationID) == "" {
				respEnv.Meta.Set(peer.HeaderCorrelationID, cid)
			}
		}
		encTarget := respEnv
		if encTarget == nil {
			encTarget = reqEnv
		}
		if reqEnv != nil && len(reqEnv.Meta) > 0 {
			errCtx = codec.WithRequestMeta(errCtx, reqEnv.Meta)
		}
		respPkt := s.encodeUnaryResponse(errCtx, proto.Codec(), encTarget, s.wireErr(outErr, info), reqSpec, reg, cid)
		if respPkt != nil {
			if cid != "" {
				if respPkt.Headers == nil {
					respPkt.Headers = make(message.Metadata)
				}
				respPkt.Headers.Set(peer.HeaderCorrelationID, cid)
				respPkt.Headers.Set(peer.HeaderFrameKind, peer.KindResponse)
			}
			writeMu.Lock()
			_ = writeResponsePacket(errCtx, ps, respPkt, &headWritten)
			writeMu.Unlock()
		}
	}

	finalizeStream := func(streamCtx context.Context, streamErr error, reqEnv *message.Envelope, reqSpec *contract.OperationSpec, reg *codec.Registry) {
		streamCtx, cancel := context.WithTimeout(streamCtx, 5*time.Second)
		defer cancel()
		if sf, ok := proto.Codec().(codec.StreamFinalizer); ok {
			writeMu.Lock()
			hw := headWritten
			writeMu.Unlock()
			endPkt, encErr := sf.EncodeStreamEnd(streamCtx, ps, hw, s.wireErr(streamErr, callInfoOf(streamCtx)), reqSpec, reg)
			if encErr != nil {
				s.logger.Error("argos: stream end encoding failed", "code", errors.CodeOf(encErr))
				return
			}
			if endPkt != nil {
				writeMu.Lock()
				if err := writeResponsePacket(streamCtx, ps, endPkt, &headWritten); err != nil {
					s.logger.Error("argos: stream finalization failed", "code", errors.CodeOf(err))
				}
				writeMu.Unlock()
			}
			return
		}
		if streamErr != nil {
			respPkt, encErr := proto.Codec().EncodeResponse(streamCtx, reqEnv, s.wireErr(streamErr, callInfoOf(streamCtx)), reqSpec, reg)
			if encErr == nil && respPkt != nil {
				writeMu.Lock()
				_ = writeResponsePacket(streamCtx, ps, respPkt, &headWritten)
				writeMu.Unlock()
			}
		}
	}

	// Head-driven protocols (gRPC, Connect) resolve streaming metadata from StreamHead before
	// waiting for request body frames (allowing 0-message ClientStream and server-sends-first BidiStream).
	if shr, ok := proto.Codec().(codec.StreamHeadResolver); ok {
		headEnv, headSpec, headErr := shr.ResolveStreamHead(ctx, ps, s.contracts, reg)
		ctx = transport.WithStreamHead(ctx, ps.Head())
		if headEnv == nil {
			headEnv = &message.Envelope{Meta: ps.Head().Headers.Clone()}
			if headSpec != nil && headSpec.Operation != nil {
				headEnv.Service = headSpec.Operation.Service
				headEnv.Method = headSpec.Operation.Name
				headEnv.Pattern = pipeline.MessagePattern(headSpec.Operation.Pattern)
			}
		}
		headEnv.Session = session
		if headErr != nil {
			callInfo := buildServerCallInfo(proto.Name(), headEnv, headSpec, session, ps)
			callCtx := pipeline.WithCallInfo(ctx, callInfo)
			dispatchError(callCtx, callInfo, headEnv, headSpec, headErr, "", reg)
			return
		}
		if headSpec != nil && headSpec.Operation != nil && isStreamingPattern(headSpec.Operation.Pattern) {
			callInfo := buildServerCallInfo(proto.Name(), headEnv, headSpec, session, ps)
			callCtx, cancelDl := applyDeadlineMeta(pipeline.WithCallInfo(ctx, callInfo), headEnv.Meta)
			defer cancelDl()

			fullMethod := headSpec.Operation.FullMethod()
			s.mu.RLock()
			streamH, isStream := s.streamHandlers[fullMethod]
			s.mu.RUnlock()
			if !isStream {
				unimpl := errors.Newf(errors.CodeUnimplemented, "stream handler %s not found", fullMethod)
				dispatchError(callCtx, callInfo, headEnv, headSpec, unimpl, "", reg)
				return
			}

			if !s.admit() {
				dispatchError(callCtx, callInfo, headEnv, headSpec, errDraining(), "", reg)
				return
			}
			streamCtx := callCtx
			var finishScope func()
			if rsh, ok := proto.(protocol.RequestScopeHook); ok {
				streamCtx, finishScope = rsh.StartRequest(callCtx, headEnv)
				if finishScope != nil {
					defer finishScope()
				}
			}
			st := &serverPipelineStream{
				ctx:         streamCtx,
				ps:          ps,
				codec:       proto.Codec(),
				contracts:   s.contracts,
				reg:         reg,
				spec:        headSpec,
				session:     session,
				first:       nil,
				writeMu:     &writeMu,
				headWritten: &headWritten,
				control:     proto.ControlHandler(),
			}
			wrapped := s.filterChain.WrapStream(callInfo, func(hCtx context.Context, sw pipeline.Stream) error {
				st.setContext(hCtx)
				return streamH(hCtx, sw)
			})
			streamErr := s.callStream(streamCtx, wrapped, st, callInfo)
			finalizeStream(pipeline.WithCallInfo(ctx, callInfo), streamErr, headEnv, headSpec, reg)
			s.inFlight.Done()
			return
		}
		// Cache resolved unary head so the first DecodeRequest avoids re-parsing headers and -bin metadata.
		ctx = codec.WithResolvedHead(ctx, headEnv, headSpec)
	}

	// dispatchPacket decodes and dispatches one request packet. inStream marks
	// packets demultiplexed from inside an active stream's Recv. It returns
	// true when the connection loop must stop.
	var dispatchPacket func(pkt *transport.Packet, inStream bool) bool
	dispatchPacket = func(pkt *transport.Packet, inStream bool) bool {
		var td *trackedDelivery
		if pkt != nil && pkt.Delivery != nil {
			td = wrapTrackedDelivery(pkt.Delivery)
			pkt.Delivery = td
		}
		decodeCtx := ctx
		env, spec, decodeErr := proto.Codec().DecodeRequest(decodeCtx, ps, pkt, s.contracts, reg)
		if env == nil {
			env = &message.Envelope{Meta: message.Metadata{}}
			if pkt != nil && len(pkt.Headers) > 0 {
				env.Meta = pkt.Headers.Clone()
			}
			if spec != nil && spec.Operation != nil {
				env.Service = spec.Operation.Service
				env.Method = spec.Operation.Name
				env.Pattern = pipeline.MessagePattern(spec.Operation.Pattern)
			}
		}
		if env.Delivery == nil && td != nil {
			env.Delivery = td
		} else if env.Delivery != nil {
			env.Delivery = wrapTrackedDelivery(env.Delivery)
		}
		env.Session = session
		callInfo := buildServerCallInfo(proto.Name(), env, spec, session, ps)
		callCtx := pipeline.WithCallInfo(ctx, callInfo)
		if len(env.Meta) > 0 {
			callCtx = codec.WithRequestMeta(callCtx, env.Meta)
		}

		corrID := ""
		if pkt != nil {
			corrID = pkt.Headers.Get(peer.HeaderCorrelationID)
		}
		if corrID == "" && env != nil {
			corrID = env.Meta.Get(peer.HeaderCorrelationID)
		}

		if decodeErr != nil {
			dispatchError(callCtx, callInfo, env, spec, decodeErr, corrID, reg)
			return false
		}

		fullMethod := strings.Trim(strings.TrimSpace(env.Service), "/") + "/" + strings.Trim(strings.TrimSpace(env.Method), "/")
		s.mu.RLock()
		unaryH, isUnary := s.unaryHandlers[fullMethod]
		streamH, isStream := s.streamHandlers[fullMethod]
		s.mu.RUnlock()

		// Stream handlers own the PacketStream until completion.
		if isStream || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)) {
			if inStream {
				busy := errors.New(errors.CodeUnavailable, "connection is owned by an active stream; open a new connection for nested streams").
					WithDomain(errors.DomainFramework).WithRetryable(true)
				dispatchError(callCtx, callInfo, env, spec, busy, corrID, reg)
				return false
			}
			if !isStream {
				unimpl := errors.Newf(errors.CodeUnimplemented, "stream handler %s not found", fullMethod)
				dispatchError(callCtx, callInfo, env, spec, unimpl, corrID, reg)
				return true
			}
			if !s.admit() {
				dispatchError(callCtx, callInfo, env, spec, errDraining(), corrID, reg)
				return true
			}
			streamCtx, cancelDl := applyDeadlineMeta(callCtx, env.Meta)
			var finishScope func()
			if rsh, ok := proto.(protocol.RequestScopeHook); ok {
				streamCtx, finishScope = rsh.StartRequest(streamCtx, env)
			}
			st := &serverPipelineStream{
				ctx:         streamCtx,
				ps:          ps,
				codec:       proto.Codec(),
				contracts:   s.contracts,
				reg:         reg,
				spec:        spec,
				session:     session,
				first:       env,
				writeMu:     &writeMu,
				headWritten: &headWritten,
				control:     proto.ControlHandler(),
				corrID:      corrID,
				demux:       func(p *transport.Packet) bool { return dispatchPacket(p, true) },
			}
			wrapped := s.filterChain.WrapStream(callInfo, func(hCtx context.Context, sw pipeline.Stream) error {
				st.setContext(hCtx)
				return streamH(hCtx, sw)
			})
			streamErr := s.callStream(streamCtx, wrapped, st, callInfo)
			finalizeStream(callCtx, streamErr, env, spec, reg)
			if finishScope != nil {
				finishScope()
			}
			cancelDl()
			s.inFlight.Done()
			return true
		}

		if !isUnary {
			unimpl := errors.Newf(errors.CodeUnimplemented, "unary handler %s not found", fullMethod)
			dispatchError(callCtx, callInfo, env, spec, unimpl, corrID, reg)
			return false
		}

		// Per-connection backpressure: stop reading until a slot frees up.
		if connSem != nil {
			select {
			case connSem <- struct{}{}:
			case <-ctx.Done():
				return true
			}
		}
		if !s.admit() {
			if connSem != nil {
				<-connSem
			}
			dispatchError(callCtx, callInfo, env, spec, errDraining(), corrID, reg)
			return true
		}
		connWg.Add(1)
		go func(reqCtx context.Context, info pipeline.CallInfo, reqEnv *message.Envelope, reqSpec *contract.OperationSpec, h pipeline.Handler, cid string) {
			defer s.inFlight.Done()
			defer connWg.Done()
			// A transferred delivery keeps both lifetime counters, not the
			// handler admission slot. Wait before releasing the PacketStream.
			var pending *deferredDelivery
			defer func() {
				if connSem != nil {
					<-connSem
				}
				if pending != nil {
					pending.wait()
				}
			}()
			dlCtx, cancelDl := applyDeadlineMeta(reqCtx, reqEnv.Meta)
			defer cancelDl()
			handlerCtx := dlCtx
			if rsh, ok := proto.(protocol.RequestScopeHook); ok {
				var finish func()
				handlerCtx, finish = rsh.StartRequest(dlCtx, reqEnv)
				if finish != nil {
					defer finish()
				}
			}
			oneWay := reqEnv.Pattern == message.PatternOneWay
			delivery, _ := reqEnv.Delivery.(*trackedDelivery)
			var scope *deliveryScope
			if oneWay && delivery != nil && s.deferred != nil {
				if source, ok := delivery.inner.(message.DeferredDeliverySource); ok {
					scope = &deliveryScope{trackedDelivery: delivery, source: source, srv: s, conn: ctx}
					reqEnv.Delivery = scope
					handlerCtx = context.WithValue(handlerCtx, deliveryKey{}, scope)
				}
			}
			wrapped := s.filterChain.WrapUnary(info, h)
			respEnv, respErr := s.callUnary(handlerCtx, wrapped, reqEnv, info)
			if oneWay {
				if scope != nil {
					pending = scope.finish(respErr)
				}
				if pending == nil {
					s.autoSettleDelivery(dlCtx, delivery, respErr)
				}
				return
			}
			if cid != "" {
				if respEnv == nil {
					respEnv = &message.Envelope{Meta: make(message.Metadata)}
				} else if respEnv.Meta == nil {
					respEnv.Meta = make(message.Metadata)
				}
				if respEnv.Meta.Get(peer.HeaderCorrelationID) == "" {
					respEnv.Meta.Set(peer.HeaderCorrelationID, cid)
				}
			}
			respPkt := s.encodeUnaryResponse(handlerCtx, proto.Codec(), respEnv, s.wireErr(respErr, info), reqSpec, reg, cid)
			if respPkt != nil {
				if cid != "" {
					if respPkt.Headers == nil {
						respPkt.Headers = make(message.Metadata)
					}
					respPkt.Headers.Set(peer.HeaderCorrelationID, cid)
					respPkt.Headers.Set(peer.HeaderFrameKind, peer.KindResponse)
				}
				writeMu.Lock()
				if err := writeResponsePacket(dlCtx, ps, respPkt, &headWritten); err != nil {
					s.logger.Error("argos: response write failed", "code", errors.CodeOf(err))
				}
				writeMu.Unlock()
			}
			if delivery != nil {
				s.autoSettleDelivery(dlCtx, delivery, respErr)
			}
		}(callCtx, callInfo, env, spec, unaryH, corrID)
		return false
	}

	for {
		if s.draining.Load() {
			closeSession(errDraining())
			return
		}
		pkt, err := ps.ReadPacket(ctx)
		if err != nil {
			closeSession(err)
			if err != io.EOF {
				cancelHandlers()
			}
			var ae *errors.Error
			if err != io.EOF && !stderrors.Is(err, context.Canceled) && stderrors.As(err, &ae) && ae != nil && ae.Code != errors.CodeCanceled && ae.Code != errors.CodeUnavailable && connCtx.Err() == nil {
				errWriteCtx, cancelWrite := context.WithTimeout(connCtx, 5*time.Second)
				reqEnv := &message.Envelope{
					Service: ps.Head().Path,
					Meta:    ps.Head().Headers.Clone(),
				}
				respPkt, encErr := proto.Codec().EncodeResponse(errWriteCtx, reqEnv, s.wireErr(ae, pipeline.CallInfo{}), nil, reg)
				if encErr == nil && respPkt != nil {
					writeMu.Lock()
					_ = writeResponsePacket(errWriteCtx, ps, respPkt, &headWritten)
					writeMu.Unlock()
				}
				cancelWrite()
			}
			return
		}
		if pkt == nil {
			continue
		}
		if ch := proto.ControlHandler(); ch != nil {
			handled, err := ch.HandleControl(ctx, ctrlStream, pkt)
			if err != nil {
				closeSession(err)
				return
			}
			if handled {
				continue
			}
		}

		if dispatchPacket(pkt, false) {
			return
		}
	}
}

func applyDeadlineMeta(ctx context.Context, meta message.Metadata) (context.Context, context.CancelFunc) {
	if len(meta) == 0 {
		return ctx, func() {}
	}
	raw := meta.Get(message.MetaDeadline)
	if raw == "" {
		return ctx, func() {}
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms <= 0 {
		return ctx, func() {}
	}
	if ms > int64(maxDeadline/time.Millisecond) {
		ms = int64(maxDeadline / time.Millisecond)
	}
	return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
}

// maxDeadline clamps peer-supplied deadlines so ms→Duration cannot overflow.
const maxDeadline = 100 * 365 * 24 * time.Hour

func headAddrs(h transport.StreamHead) (peerAddr, localAddr string) {
	if len(h.Attrs) == 0 {
		return "", ""
	}
	return h.Attrs["remote_addr"], h.Attrs["local_addr"]
}

func buildServerCallInfo(protoName string, env *message.Envelope, spec *contract.OperationSpec, session message.SessionView, ps transport.PacketStream) pipeline.CallInfo {
	peerAddr, localAddr := headAddrs(ps.Head())
	if session != nil {
		if r := session.RemoteAddr(); r != "" {
			peerAddr = r
		}
		if l := session.LocalAddr(); l != "" {
			localAddr = l
		}
	}
	info := pipeline.CallInfo{
		Stage:     pipeline.StageServer,
		Protocol:  protoName,
		Session:   session,
		PeerAddr:  peerAddr,
		LocalAddr: localAddr,
	}
	if spec != nil && spec.Operation != nil {
		info.Operation = spec.Operation
		info.Service = spec.Operation.Service
		info.Method = spec.Operation.Name
		info.Pattern = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	if env != nil {
		if env.Service != "" {
			info.Service = env.Service
		}
		if env.Method != "" {
			info.Method = env.Method
		}
		if env.Pattern != 0 {
			info.Pattern = env.Pattern
		}
	}
	return info
}

// encodeUnaryResponse checks the payload before committing success headers.
// A small send budget may not even fit the protocol's normal error body.
func (s *Server) encodeUnaryResponse(ctx context.Context, c codec.EnvelopeCodec, env *message.Envelope, callErr error, spec *contract.OperationSpec, reg *codec.Registry, cid string) *transport.Packet {
	pkt, err := c.EncodeResponse(ctx, env, callErr, spec, reg)
	maxSend := reg.EffectiveMaxSendSize()
	if err == nil && (pkt == nil || len(pkt.Payload) <= maxSend) {
		return pkt
	}

	failure := errors.New(errors.CodeInternal, "response encoding failed")
	status := "500"
	if err == nil || errors.CodeOf(err) == errors.CodeResourceExhausted {
		failure = errors.New(errors.CodeResourceExhausted, "response exceeds send limit")
		status = "429"
	}
	s.logger.Error("argos: response encoding failed", "code", failure.Code)
	fallback := &message.Envelope{}
	if cid != "" {
		fallback.Meta = message.Metadata{peer.HeaderCorrelationID: {cid}}
	}
	pkt, err = c.EncodeResponse(ctx, fallback, failure, spec, reg)
	if err == nil && pkt != nil && len(pkt.Payload) <= maxSend {
		return pkt
	}
	if head, ok := transport.StreamHeadFromContext(ctx); ok && head.Method != "" {
		return &transport.Packet{Attrs: map[string]string{"http.status": status, "http.skip_empty_write": "true"}}
	}
	return nil
}

func writeResponsePacket(ctx context.Context, ps transport.PacketStream, respPkt *transport.Packet, headWritten *bool) error {
	if respPkt == nil {
		return nil
	}
	if !*headWritten && (len(respPkt.Headers) > 0 || len(respPkt.Attrs) > 0) {
		if err := ps.WriteHead(ctx, transport.StreamHead{
			Headers: respPkt.Headers,
			Attrs:   respPkt.Attrs,
		}); err != nil {
			return err
		}
		*headWritten = true
	}
	if respPkt.Attrs["http.trailers_only"] == "true" && len(respPkt.Payload) == 0 {
		if len(respPkt.Trailers) > 0 {
			return ps.WriteTrailers(respPkt.Trailers)
		}
		return nil
	}
	if len(respPkt.Payload) > 0 || respPkt.Attrs["http.skip_empty_write"] != "true" {
		if err := ps.WritePacket(ctx, respPkt); err != nil {
			return err
		}
	}
	for _, extra := range respPkt.Extra {
		if extra == nil {
			continue
		}
		if err := ps.WritePacket(ctx, extra); err != nil {
			return err
		}
	}
	if len(respPkt.Trailers) > 0 {
		return ps.WriteTrailers(respPkt.Trailers)
	}
	return nil
}

func isStreamingPattern(p contract.Pattern) bool {
	return p == contract.PatternServerStream || p == contract.PatternClientStream || p == contract.PatternBidiStream
}

type serverPipelineStream struct {
	ctxMu       sync.RWMutex
	ctx         context.Context
	ps          transport.PacketStream
	codec       codec.EnvelopeCodec
	contracts   contract.OperationLookup
	reg         *codec.Registry
	spec        *contract.OperationSpec
	session     message.SessionView
	first       *message.Envelope
	writeMu     *sync.Mutex
	headWritten *bool
	// control consumes L2 control frames before they reach the handler.
	control protocol.ControlHandler
	// corrID is the stream's own correlation id; packets carrying a different
	// non-empty correlation id are multiplexed calls handed to demux.
	corrID string
	demux  func(*transport.Packet) bool
}

func (s *serverPipelineStream) setContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	s.ctxMu.Lock()
	s.ctx = ctx
	s.ctxMu.Unlock()
}

func (s *serverPipelineStream) Context() context.Context {
	s.ctxMu.RLock()
	defer s.ctxMu.RUnlock()
	return s.ctx
}
func (s *serverPipelineStream) Meta() message.Metadata       { return s.ps.Head().Headers.Clone() }
func (s *serverPipelineStream) Session() message.SessionView { return s.session }
func (s *serverPipelineStream) CloseSend() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.ps.CloseWrite()
}

func (s *serverPipelineStream) Recv() (*message.Envelope, error) {
	if s.first != nil {
		env := s.first
		s.first = nil
		return env, nil
	}
	curCtx := s.Context()
	ctrlStream := &lockedWritePacketStream{PacketStream: s.ps, mu: s.writeMu}
	var pkt *transport.Packet
	for {
		p, err := s.ps.ReadPacket(curCtx)
		if err != nil {
			if err == io.EOF {
				return nil, io.EOF
			}
			return nil, err
		}
		if p == nil {
			continue
		}
		if s.control != nil {
			handled, cerr := s.control.HandleControl(curCtx, ctrlStream, p)
			if cerr != nil {
				return nil, cerr
			}
			if handled {
				continue
			}
		}
		if s.demux != nil {
			if cid := p.Headers.Get(peer.HeaderCorrelationID); cid != "" && cid != s.corrID {
				if s.demux(p) {
					return nil, io.EOF
				}
				continue
			}
		}
		pkt = p
		break
	}
	env, _, err := s.codec.DecodeRequest(curCtx, s.ps, pkt, s.contracts, s.reg)
	if err != nil {
		return nil, err
	}
	env.Session = s.session
	return env, nil
}

func (s *serverPipelineStream) Send(msg *message.Envelope) error {
	curCtx := s.Context()
	pkt, err := s.codec.EncodeResponse(curCtx, msg, nil, s.spec, s.reg)
	if err != nil {
		return err
	}
	if s.reg != nil {
		if maxSend := s.reg.EffectiveMaxSendSize(); maxSend > 0 && len(pkt.Payload) > maxSend {
			return errors.Newf(errors.CodeResourceExhausted, "response message size %d exceeds max send size %d", len(pkt.Payload), maxSend).WithDomain(errors.DomainProtocol)
		}
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writeResponsePacket(curCtx, s.ps, pkt, s.headWritten)
}

// registerError maps contract.Registry sentinel errors onto canonical codes.
func registerError(msg string, err error) error {
	if stderrors.Is(err, contract.ErrInvalidSpec) {
		return errors.Wrap(errors.CodeInvalidArgument, msg, err)
	}
	return errors.Wrap(errors.CodeAlreadyExists, msg, err)
}

// callUnary invokes a handler chain with a last-resort panic guard so a
// handler panic becomes INTERNAL instead of crashing the process.
func (s *Server) callUnary(ctx context.Context, h pipeline.Handler, env *message.Envelope, info pipeline.CallInfo) (resp *message.Envelope, err error) {
	defer func() {
		if r := recover(); r != nil {
			resp, err = nil, s.recovered(r, info)
		}
	}()
	return h(ctx, env)
}

// callStream invokes a stream handler chain with a last-resort panic guard.
func (s *Server) callStream(ctx context.Context, h pipeline.StreamHandler, st pipeline.Stream, info pipeline.CallInfo) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = s.recovered(r, info)
		}
	}()
	return h(ctx, st)
}

func (s *Server) recovered(r any, info pipeline.CallInfo) error {
	s.logger.Error("argos: recovered handler panic",
		"service", info.Service, "method", info.Method, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	return errors.New(errors.CodeInternal, "internal error").WithDomain(errors.DomainFramework)
}

// wireErr converts err into the form sent to the remote caller. Unless
// WithExposeInternalErrors(true) is set, opaque errors are logged and replaced
// by a generic message, and debug details/causes are stripped.
func (s *Server) wireErr(err error, info pipeline.CallInfo) error {
	if err == nil {
		return nil
	}
	if s.exposeInternal {
		return err
	}
	pub := errors.Sanitize(err)
	if errors.IsOpaque(pub.Code) {
		s.logger.Error("argos: internal error returned to caller",
			"service", info.Service, "method", info.Method, "code", pub.Code.String(), "error", err.Error())
	}
	return pub
}

func callInfoOf(ctx context.Context) pipeline.CallInfo {
	ci, _ := pipeline.CallInfoFromContext(ctx)
	return ci
}
