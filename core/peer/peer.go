// Package peer implements the symmetric bidirectional Peer abstraction capable of
// both handling inbound requests and invoking outbound requests over a shared PacketStream.
package peer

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
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

const (
	HeaderCorrelationID = "x-argos-corr-id"
	HeaderFrameKind     = "x-argos-kind"
	KindRequest         = "request"
	KindResponse        = "response"
)

// DefaultMaxConcurrentRequestsPerConn bounds concurrently executing inbound unary
// requests on one Peer session.
const DefaultMaxConcurrentRequestsPerConn = 1024

// Role indicates whether this Peer acts as the Server or Client side during handshake.
type Role uint8

const (
	RoleServer Role = iota + 1
	RoleClient
)

// Classifier extracts a correlation ID and identifies whether an incoming Packet is a response.
type Classifier func(pkt *transport.Packet) (corrID string, isResponse bool)

// Option configures a Peer.
type Option func(*Peer)

// WithRole sets whether Handshaker runs ServerHandshake or ClientHandshake.
func WithRole(r Role) Option {
	return func(p *Peer) { p.role = r }
}

// WithContracts sets the OperationLookup used to decode inbound requests.
func WithContracts(reg *contract.Registry) Option {
	return func(p *Peer) {
		if reg != nil {
			p.contracts = reg
		}
	}
}

// WithInboundInterceptors appends interceptors for inbound requests handled by this Peer.
func WithInboundInterceptors(ints ...pipeline.Interceptor) Option {
	return func(p *Peer) {
		for _, ic := range ints {
			if ic == nil {
				continue
			}
			p.localInbound = append(p.localInbound, pipeline.FilterSpec{
				Name:        fmt.Sprintf("inline-inbound-%d", len(p.localInbound)),
				Priority:    pipeline.PriorityBusiness,
				Stages:      []pipeline.Stage{pipeline.StagePeerInbound},
				Interceptor: ic,
			})
		}
	}
}

// WithOutboundInterceptors appends interceptors for outbound Invoke calls from this Peer.
func WithOutboundInterceptors(ints ...pipeline.Interceptor) Option {
	return func(p *Peer) {
		for _, ic := range ints {
			if ic == nil {
				continue
			}
			p.localOutbound = append(p.localOutbound, pipeline.FilterSpec{
				Name:        fmt.Sprintf("inline-outbound-%d", len(p.localOutbound)),
				Priority:    pipeline.PriorityBusiness,
				Stages:      []pipeline.Stage{pipeline.StagePeerOutbound},
				Interceptor: ic,
			})
		}
	}
}

// WithInboundFilters attaches FilterSpecs for inbound Peer dispatches.
func WithInboundFilters(specs ...pipeline.FilterSpec) Option {
	return func(p *Peer) {
		for _, sp := range specs {
			if len(sp.Stages) == 0 {
				sp.Stages = []pipeline.Stage{pipeline.StagePeerInbound}
			}
			p.localInbound = append(p.localInbound, sp.Clone())
		}
	}
}

// WithOutboundFilters attaches FilterSpecs for outbound Peer Invoke calls.
func WithOutboundFilters(specs ...pipeline.FilterSpec) Option {
	return func(p *Peer) {
		for _, sp := range specs {
			if len(sp.Stages) == 0 {
				sp.Stages = []pipeline.Stage{pipeline.StagePeerOutbound}
			}
			p.localOutbound = append(p.localOutbound, sp.Clone())
		}
	}
}

// WithInboundFilterChain supplies an external atomic FilterChain for inbound requests.
func WithInboundFilterChain(chain *pipeline.FilterChain) Option {
	return func(p *Peer) {
		if chain != nil {
			p.inboundChain = chain
		}
	}
}

// WithOutboundFilterChain supplies an external atomic FilterChain for outbound requests.
func WithOutboundFilterChain(chain *pipeline.FilterChain) Option {
	return func(p *Peer) {
		if chain != nil {
			p.outboundChain = chain
		}
	}
}

// WithPacketFilters attaches optional low-level PacketFilterSpecs to this Peer.
func WithPacketFilters(specs ...transport.PacketFilterSpec) Option {
	return func(p *Peer) {
		for _, sp := range specs {
			p.localPacket = append(p.localPacket, sp.Clone())
		}
	}
}

// WithPacketFilterChain supplies an external atomic PacketFilterChain to this Peer.
func WithPacketFilterChain(chain *transport.PacketFilterChain) Option {
	return func(p *Peer) {
		if chain != nil {
			p.packetFilters = chain
		}
	}
}

// WithMaxConcurrentRequestsPerConn bounds concurrently executing inbound unary
// requests on this Peer. When reached, Run pauses reading further frames until
// an in-flight request completes. n <= 0 disables the bound.
func WithMaxConcurrentRequestsPerConn(n int) Option {
	return func(p *Peer) {
		p.maxConnConcurrency = n
	}
}

// WithLogger sets the logger used for recovered handler panics.
func WithLogger(logger *slog.Logger) Option {
	return func(p *Peer) {
		if logger != nil {
			p.logger = logger
		}
	}
}

// WithExposeInternalErrors controls whether UNKNOWN / INTERNAL / DATA_LOSS
// messages, Detail.Debug payloads and causes are sent to the remote peer
// verbatim. Default false (sanitized via errors.Sanitize, original logged).
func WithExposeInternalErrors(expose bool) Option {
	return func(p *Peer) {
		p.exposeInternal = expose
	}
}

// WithClassifier customizes correlation ID extraction for non-Argos protocols (e.g. JSON-RPC id).
func WithClassifier(fn Classifier) Option {
	return func(p *Peer) {
		if fn != nil {
			p.classifier = fn
		}
	}
}

// Peer is a symmetric bidirectional message endpoint running over a PacketStream.
type Peer struct {
	ps            transport.PacketStream
	proto         protocol.Protocol
	role          Role
	contracts     *contract.Registry
	handlers      map[string]pipeline.Handler
	inboundChain  *pipeline.FilterChain
	outboundChain *pipeline.FilterChain
	packetFilters *transport.PacketFilterChain
	localInbound  []pipeline.FilterSpec
	localOutbound []pipeline.FilterSpec
	localPacket   []transport.PacketFilterSpec
	classifier    Classifier
	correlator    *protocol.Correlator[string]

	mu                 sync.RWMutex
	session            message.SessionView
	nextSeq            atomic.Uint64
	writeMu            sync.Mutex
	inFlight           sync.WaitGroup
	readyOnce          sync.Once
	readyCh            chan struct{}
	readyErr           error
	logger             *slog.Logger
	maxConnConcurrency int
	state              atomic.Int32 // 0=new, 1=running, 2=stopped

	exposeInternal bool
}

// New creates a new symmetric Peer over ps using proto.
func New(ps transport.PacketStream, proto protocol.Protocol, opts ...Option) *Peer {
	p := &Peer{
		ps:                 ps,
		proto:              proto,
		role:               RoleClient,
		contracts:          contract.NewRegistry(),
		handlers:           make(map[string]pipeline.Handler),
		inboundChain:       pipeline.NewFilterChain(),
		outboundChain:      pipeline.NewFilterChain(),
		packetFilters:      transport.NewPacketFilterChain(),
		correlator:         protocol.NewCorrelator[string](),
		classifier:         defaultClassifier,
		readyCh:            make(chan struct{}),
		maxConnConcurrency: DefaultMaxConcurrentRequestsPerConn,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if len(p.localInbound) > 0 {
		sort.SliceStable(p.localInbound, func(i, j int) bool { return p.localInbound[i].Priority < p.localInbound[j].Priority })
		p.inboundChain.Append(p.localInbound...)
	}
	if len(p.localOutbound) > 0 {
		sort.SliceStable(p.localOutbound, func(i, j int) bool { return p.localOutbound[i].Priority < p.localOutbound[j].Priority })
		p.outboundChain.Append(p.localOutbound...)
	}
	if len(p.localPacket) > 0 {
		sort.SliceStable(p.localPacket, func(i, j int) bool { return p.localPacket[i].Priority < p.localPacket[j].Priority })
		p.packetFilters.Append(p.localPacket...)
	}
	return p
}

// InboundFilterChain returns the Peer's inbound FilterChain.
func (p *Peer) InboundFilterChain() *pipeline.FilterChain { return p.inboundChain }

// OutboundFilterChain returns the Peer's outbound FilterChain.
func (p *Peer) OutboundFilterChain() *pipeline.FilterChain { return p.outboundChain }

// PacketFilterChain returns the Peer's PacketFilterChain.
func (p *Peer) PacketFilterChain() *transport.PacketFilterChain { return p.packetFilters }

// LocalInboundFilters returns a copy of inbound filters added directly via Peer options.
func (p *Peer) LocalInboundFilters() []pipeline.FilterSpec {
	out := make([]pipeline.FilterSpec, len(p.localInbound))
	for i, sp := range p.localInbound {
		out[i] = sp.Clone()
	}
	return out
}

// LocalOutboundFilters returns a copy of outbound filters added directly via Peer options.
func (p *Peer) LocalOutboundFilters() []pipeline.FilterSpec {
	out := make([]pipeline.FilterSpec, len(p.localOutbound))
	for i, sp := range p.localOutbound {
		out[i] = sp.Clone()
	}
	return out
}

// LocalPacketFilters returns a copy of PacketFilters added directly via Peer options.
func (p *Peer) LocalPacketFilters() []transport.PacketFilterSpec {
	out := make([]transport.PacketFilterSpec, len(p.localPacket))
	for i, sp := range p.localPacket {
		out[i] = sp.Clone()
	}
	return out
}

func (p *Peer) markReady(err error) {
	p.readyOnce.Do(func() {
		p.readyErr = err
		close(p.readyCh)
	})
}

// Handle registers an inbound Unary/OneWay handler on the Peer.
func (p *Peer) Handle(spec *contract.OperationSpec, h pipeline.Handler) error {
	if spec == nil || spec.Operation == nil {
		return errors.New(errors.CodeInvalidArgument, "peer: operation spec cannot be nil")
	}
	if h == nil {
		return errors.New(errors.CodeInvalidArgument, "peer: handler cannot be nil")
	}
	if err := p.contracts.Register(spec); err != nil {
		return registerError("peer: failed to register contract", err)
	}
	p.mu.Lock()
	p.handlers[spec.Operation.FullMethod()] = h
	p.mu.Unlock()
	return nil
}

// Unhandle removes the inbound handler and contract registration for service/method.
// It returns true if a handler or contract entry was removed.
func (p *Peer) Unhandle(service, method string) bool {
	if p == nil {
		return false
	}
	key := strings.Trim(strings.TrimSpace(service), "/") + "/" + strings.Trim(strings.TrimSpace(method), "/")
	p.mu.Lock()
	_, hasH := p.handlers[key]
	if hasH {
		delete(p.handlers, key)
	}
	p.mu.Unlock()
	removedContract := p.contracts.Unregister(service, method)
	return hasH || removedContract
}

// Session returns the negotiated SessionView once handshake completes (may be nil).
func (p *Peer) Session() message.SessionView {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.session
}

type peerLockedWriteStream struct {
	transport.PacketStream
	mu *sync.Mutex
}

func (s *peerLockedWriteStream) WriteHead(ctx context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteHead(ctx, head)
}

func (s *peerLockedWriteStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WritePacket(ctx, pkt)
}

func (s *peerLockedWriteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteTrailers(trailers)
}

func (s *peerLockedWriteStream) CloseWrite() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.CloseWrite()
}

// Run performs optional protocol handshake and processes inbound requests & correlated responses
// until ctx cancels or ps closes/errors. Inbound handlers may run concurrently;
// correlation matches responses, not handler execution or completion order.
func (p *Peer) Run(ctx context.Context) (retErr error) {
	if p.ps == nil || p.proto == nil {
		err := errors.New(errors.CodeInvalidArgument, "peer requires non-nil PacketStream and Protocol")
		p.markReady(err)
		return err
	}
	if !p.state.CompareAndSwap(0, 1) {
		return errors.New(errors.CodeFailedPrecondition, "peer Run already active or completed")
	}
	defer func() {
		p.state.Store(2)
		closeErr := retErr
		if closeErr == nil {
			closeErr = errors.New(errors.CodeUnavailable, "peer stream closed").WithDomain(errors.DomainProtocol)
		}
		p.markReady(closeErr)
		p.correlator.Close(closeErr)
	}()

	headPeer, headLocal := peerHeadAddrs(p.ps.Head())
	reg := p.proto.CodecRegistry()
	ps := p.packetFilters.WrapPacketStream(p.ps, p.proto.Name(), headPeer, headLocal)
	ps = transport.LimitSend(ps, reg.EffectiveMaxSendSize())
	ps = transport.LimitRecv(ps, reg.EffectiveMaxRecvSize())
	p.mu.Lock()
	p.ps = ps
	p.mu.Unlock()

	// Framed streams block in the transport reader without observing ctx;
	// closing the stream on cancellation honors Run's "until ctx cancels" contract
	// across both handshake and message loop.
	stopCancelWatch := context.AfterFunc(ctx, func() { _ = ps.Close() })
	defer stopCancelWatch()

	ctrlStream := &peerLockedWriteStream{PacketStream: ps, mu: &p.writeMu}

	if hs := p.proto.Handshaker(); hs != nil {
		var (
			sess message.SessionView
			err  error
		)
		if p.role == RoleServer {
			sess, err = hs.ServerHandshake(ctx, ctrlStream)
		} else {
			sess, err = hs.ClientHandshake(ctx, ctrlStream)
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				err = errors.From(ctxErr)
			}
			p.markReady(err)
			p.correlator.Close(err)
			return err
		}
		p.mu.Lock()
		p.session = sess
		p.mu.Unlock()
	}
	p.markReady(nil)

	var closeSessionOnce sync.Once
	closeSession := func(err error) {
		sess := p.Session()
		if sess == nil {
			return
		}
		if sc, ok := p.proto.(protocol.SessionCloser); ok {
			closeSessionOnce.Do(func() {
				sc.CloseSession(sess, err)
			})
		}
	}

	// Inbound handler ctx: cancelled when the connection breaks (read error
	// other than a clean io.EOF); handlers are still awaited before Run returns.
	handlerCtx, cancelHandlers := context.WithCancel(ctx)
	defer cancelHandlers()
	// LIFO defer order: closeSession runs FIRST to unblock handlers awaiting bidirectional
	// session calls, then inFlight.Wait waits for those handlers to finish.
	defer func() {
		p.inFlight.Wait()
	}()
	defer closeSession(nil)

	var connSem chan struct{}
	if p.maxConnConcurrency > 0 {
		connSem = make(chan struct{}, p.maxConnConcurrency)
	}

	for {
		pkt, err := p.ps.ReadPacket(ctx)
		if err != nil {
			if ctx.Err() != nil {
				cancelHandlers()
				closeSession(errors.From(ctx.Err()))
				p.correlator.Close(errors.From(ctx.Err()))
				return nil
			}
			if err == io.EOF {
				closeErr := errors.Wrap(errors.CodeUnavailable, "peer connection closed", err).
					WithDomain(errors.DomainFramework).WithRetryable(true)
				closeSession(closeErr)
				p.correlator.Close(closeErr)
				return nil
			}
			cancelHandlers()
			closeSession(err)
			p.correlator.Close(err)
			if errors.CodeOf(err) == errors.CodeCanceled {
				return nil
			}
			return err
		}
		if pkt == nil {
			continue
		}

		if ch := p.proto.ControlHandler(); ch != nil {
			handled, err := ch.HandleControl(ctx, ctrlStream, pkt)
			if err != nil {
				cancelHandlers()
				closeSession(err)
				p.correlator.Close(err)
				return err
			}
			if handled {
				continue
			}
		}

		corrID, isResp := p.classifier(pkt)
		if isResp {
			p.correlator.Resolve(corrID, pkt)
			continue
		}

		if connSem != nil {
			select {
			case connSem <- struct{}{}:
			case <-ctx.Done():
				cancelHandlers()
				p.correlator.Close(errors.From(ctx.Err()))
				return nil
			}
		}

		p.inFlight.Add(1)
		go func(inPkt *transport.Packet, id string) {
			defer p.inFlight.Done()
			if connSem != nil {
				defer func() { <-connSem }()
			}
			p.handleInboundPacket(handlerCtx, inPkt, id)
		}(pkt, corrID)
	}
}

// Invoke sends an outbound request (or OneWay notification) over the Peer's PacketStream.
func (p *Peer) Invoke(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec) (*message.Envelope, error) {
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "peer: envelope cannot be nil")
	}
	select {
	case <-p.readyCh:
		if p.readyErr != nil {
			return nil, p.readyErr
		}
	case <-ctx.Done():
		return nil, errors.From(ctx.Err())
	}
	env = env.Clone()
	if env.Pattern == 0 {
		if spec != nil && spec.Operation != nil && spec.Operation.Pattern != "" {
			env.Pattern = pipeline.MessagePattern(spec.Operation.Pattern)
		} else {
			env.Pattern = message.PatternUnary
		}
	}

	sess := p.Session()
	callInfo := p.buildCallInfo(pipeline.StagePeerOutbound, env, spec, sess)
	callCtx := pipeline.WithCallInfo(ctx, callInfo)

	// A caller-pinned correlation id is honored only on the first attempt so
	// retries/hedging never reuse an abandoned correlation id.
	pinnedCorrID := env.Meta.Get(HeaderCorrelationID)
	var attemptSeq atomic.Int32

	base := func(callCtx context.Context, reqEnv *message.Envelope) (*message.Envelope, error) {
		attempt := attemptSeq.Add(1)
		// Never mutate the caller's envelope metadata.
		attemptEnv := reqEnv.Clone()
		attemptEnv.Meta = message.EnsureMetadata(attemptEnv.Meta)
		reqEnv = attemptEnv
		if reqEnv.Pattern == message.PatternOneWay {
			pkt, err := p.proto.Codec().EncodeRequest(callCtx, reqEnv, spec, p.proto.CodecRegistry())
			if err != nil {
				return nil, err
			}
			if pkt == nil {
				pkt = &transport.Packet{}
			}
			if pkt.Headers == nil {
				pkt.Headers = make(message.Metadata)
			}
			if pkt.Headers.Get(HeaderFrameKind) == "" {
				pkt.Headers.Set(HeaderFrameKind, KindRequest)
			}
			if err := p.writePacket(callCtx, pkt); err != nil {
				return nil, err
			}
			return nil, nil
		}

		corrID := ""
		if attempt == 1 {
			corrID = pinnedCorrID
		}
		if corrID == "" {
			corrID = fmt.Sprintf("p-%d", p.nextSeq.Add(1))
		}
		reqEnv.Meta.Set(HeaderCorrelationID, corrID)
		reqEnv.Meta.Set(HeaderFrameKind, KindRequest)

		pending, err := p.correlator.Register(corrID)
		if err != nil {
			return nil, err
		}

		pkt, err := p.proto.Codec().EncodeRequest(callCtx, reqEnv, spec, p.proto.CodecRegistry())
		if err != nil {
			pending.Cancel()
			return nil, err
		}
		if pkt == nil {
			pkt = &transport.Packet{}
		}
		if pkt.Headers == nil {
			pkt.Headers = make(message.Metadata)
		}
		if pkt.Headers.Get(HeaderCorrelationID) == "" {
			pkt.Headers.Set(HeaderCorrelationID, corrID)
		}
		if pkt.Headers.Get(HeaderFrameKind) == "" {
			pkt.Headers.Set(HeaderFrameKind, KindRequest)
		}

		if err := p.writePacket(callCtx, pkt); err != nil {
			pending.Cancel()
			return nil, err
		}

		respPkt, err := pending.Wait(callCtx)
		if err != nil {
			return nil, err
		}
		p.mu.RLock()
		curPS := p.ps
		p.mu.RUnlock()
		respEnv, err := p.proto.Codec().DecodeResponse(callCtx, curPS, respPkt, spec, p.proto.CodecRegistry())
		if err != nil {
			return nil, err
		}
		if respEnv != nil {
			respEnv.Session = p.Session()
		}
		return respEnv, nil
	}

	chain := p.outboundChain.WrapUnary(callInfo, base)
	return chain(callCtx, env)
}

const maxPeerDeadline = 100 * 365 * 24 * time.Hour

func applyPeerDeadlineMeta(ctx context.Context, meta message.Metadata) (context.Context, context.CancelFunc) {
	raw := meta.Get(message.MetaDeadline)
	if raw == "" {
		return ctx, func() {}
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 {
		return ctx, func() {}
	}
	if ms == 0 {
		return context.WithTimeout(ctx, 0)
	}
	if ms > int64(maxPeerDeadline/time.Millisecond) {
		ms = int64(maxPeerDeadline / time.Millisecond)
	}
	return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
}

func (p *Peer) handleInboundPacket(ctx context.Context, pkt *transport.Packet, corrID string) {
	reg := p.proto.CodecRegistry()
	sess := p.Session()
	p.mu.RLock()
	curPS := p.ps
	p.mu.RUnlock()
	env, spec, decodeErr := p.proto.Codec().DecodeRequest(ctx, curPS, pkt, p.contracts, reg)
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
	// Strip wire correlation control headers so outbound callbacks cloning inEnv.Meta
	// never accidentally pin the inbound correlation ID.
	if env.Meta != nil {
		env.Meta.Del(HeaderCorrelationID)
		env.Meta.Del(HeaderFrameKind)
	}
	env.Session = sess
	callInfo := p.buildCallInfo(pipeline.StagePeerInbound, env, spec, sess)
	callCtx := pipeline.WithCallInfo(ctx, callInfo)
	if len(env.Meta) > 0 {
		callCtx = codec.WithRequestMeta(callCtx, env.Meta)
	}
	callCtx, cancelDl := applyPeerDeadlineMeta(callCtx, env.Meta)
	defer cancelDl()

	if decodeErr != nil {
		wrapped := p.inboundChain.WrapUnary(callInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, decodeErr
		})
		respEnv, outErr := p.callUnary(callCtx, wrapped, env, callInfo)
		if outErr == nil && respEnv == nil {
			outErr = decodeErr
		}
		if env.Pattern == message.PatternOneWay {
			return
		}
		if respEnv == nil {
			respEnv = env
		}
		p.sendResponse(callCtx, callCtx, respEnv, outErr, spec, corrID)
		return
	}

	fullKey := strings.Trim(strings.TrimSpace(env.Service), "/") + "/" + strings.Trim(strings.TrimSpace(env.Method), "/")
	p.mu.RLock()
	h, ok := p.handlers[fullKey]
	p.mu.RUnlock()
	if !ok {
		unimpl := errors.Newf(errors.CodeUnimplemented, "method %s not registered on peer", env.FullMethod())
		wrapped := p.inboundChain.WrapUnary(callInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, unimpl
		})
		respEnv, outErr := p.callUnary(callCtx, wrapped, env, callInfo)
		if outErr == nil && respEnv == nil {
			outErr = unimpl
		}
		if env.Pattern == message.PatternOneWay {
			return
		}
		if respEnv == nil {
			respEnv = env
		}
		p.sendResponse(callCtx, callCtx, respEnv, outErr, spec, corrID)
		return
	}

	handlerCtx := callCtx
	if rsh, ok := p.proto.(protocol.RequestScopeHook); ok {
		var finish func()
		handlerCtx, finish = rsh.StartRequest(callCtx, env)
		if finish != nil {
			defer finish()
		}
	}
	wrapped := p.inboundChain.WrapUnary(callInfo, h)
	respEnv, respErr := p.callUnary(handlerCtx, wrapped, env, callInfo)
	if env.Pattern == message.PatternOneWay {
		return
	}
	p.sendResponse(handlerCtx, callCtx, respEnv, respErr, spec, corrID)
}

func peerHeadAddrs(h transport.StreamHead) (peerAddr, localAddr string) {
	if len(h.Attrs) == 0 {
		return "", ""
	}
	return h.Attrs["remote_addr"], h.Attrs["local_addr"]
}

func (p *Peer) buildCallInfo(stage pipeline.Stage, env *message.Envelope, spec *contract.OperationSpec, sess message.SessionView) pipeline.CallInfo {
	var peerAddr, localAddr string
	p.mu.RLock()
	curPS := p.ps
	p.mu.RUnlock()
	if curPS != nil {
		peerAddr, localAddr = peerHeadAddrs(curPS.Head())
	}
	if sess != nil {
		if r := sess.RemoteAddr(); r != "" {
			peerAddr = r
		}
		if l := sess.LocalAddr(); l != "" {
			localAddr = l
		}
	}
	info := pipeline.CallInfo{
		Stage:     stage,
		Protocol:  p.proto.Name(),
		Session:   sess,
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

func (p *Peer) sendResponse(encCtx, writeCtx context.Context, respEnv *message.Envelope, respErr error, spec *contract.OperationSpec, corrID string) {
	if corrID != "" {
		if respEnv == nil {
			respEnv = &message.Envelope{Meta: make(message.Metadata)}
		} else if respEnv.Meta == nil {
			respEnv.Meta = make(message.Metadata)
		}
		if respEnv.Meta.Get(HeaderCorrelationID) == "" {
			respEnv.Meta.Set(HeaderCorrelationID, corrID)
		}
	}
	reg := p.proto.CodecRegistry()
	maxSend := reg.EffectiveMaxSendSize()
	pkt, err := p.proto.Codec().EncodeResponse(encCtx, respEnv, p.wireErr(encCtx, respErr), spec, reg)
	if err != nil || pkt == nil || len(pkt.Payload) > maxSend {
		failure := errors.New(errors.CodeInternal, "peer response encoding failed").WithDomain(errors.DomainProtocol)
		if err == nil && pkt != nil && len(pkt.Payload) > maxSend {
			failure = errors.New(errors.CodeResourceExhausted, "peer response exceeds send limit").WithDomain(errors.DomainProtocol)
		} else if err != nil {
			failure = errors.Wrap(errors.CodeInternal, "peer response encoding failed", err).WithDomain(errors.DomainProtocol)
		}
		if p.logger != nil {
			p.logger.Error("argos: peer response encoding failed", "code", failure.Code)
		}
		fallback := &message.Envelope{Meta: make(message.Metadata)}
		if corrID != "" {
			fallback.Meta.Set(HeaderCorrelationID, corrID)
		}
		pkt, err = p.proto.Codec().EncodeResponse(encCtx, fallback, failure, spec, reg)
		if err != nil || pkt == nil || len(pkt.Payload) > maxSend {
			return
		}
	}
	if len(pkt.Payload) == 0 && pkt.Attrs["http.skip_empty_write"] == "true" {
		return
	}
	if pkt.Headers == nil {
		pkt.Headers = make(message.Metadata)
	}
	if corrID != "" {
		pkt.Headers.Set(HeaderCorrelationID, corrID)
	}
	pkt.Headers.Set(HeaderFrameKind, KindResponse)
	if wErr := p.writePacket(writeCtx, pkt); wErr != nil {
		if errors.CodeOf(wErr) == errors.CodeResourceExhausted {
			fallback := &message.Envelope{Meta: make(message.Metadata)}
			if corrID != "" {
				fallback.Meta.Set(HeaderCorrelationID, corrID)
			}
			fbErr := errors.New(errors.CodeResourceExhausted, "peer response exceeds send limit").WithDomain(errors.DomainProtocol)
			if fbPkt, encErr := p.proto.Codec().EncodeResponse(encCtx, fallback, fbErr, spec, reg); encErr == nil && fbPkt != nil && len(fbPkt.Payload) <= maxSend {
				if fbPkt.Headers == nil {
					fbPkt.Headers = make(message.Metadata)
				}
				if corrID != "" {
					fbPkt.Headers.Set(HeaderCorrelationID, corrID)
				}
				fbPkt.Headers.Set(HeaderFrameKind, KindResponse)
				_ = p.writePacket(writeCtx, fbPkt)
			}
		} else if p.logger != nil {
			p.logger.Error("argos: peer response write failed", "code", errors.CodeOf(wErr))
		}
	}
}

func (p *Peer) writePacket(ctx context.Context, pkt *transport.Packet) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return p.ps.WritePacket(ctx, pkt)
}

func defaultClassifier(pkt *transport.Packet) (string, bool) {
	if pkt == nil || len(pkt.Headers) == 0 {
		return "", false
	}
	id := pkt.Headers.Get(HeaderCorrelationID)
	isResp := pkt.Headers.Get(HeaderFrameKind) == KindResponse
	return id, isResp
}

// registerError maps contract.Registry sentinel errors onto canonical codes.
func registerError(msg string, err error) error {
	if stderrors.Is(err, contract.ErrInvalidSpec) {
		return errors.Wrap(errors.CodeInvalidArgument, msg, err)
	}
	return errors.Wrap(errors.CodeAlreadyExists, msg, err)
}

// callUnary invokes an inbound handler chain with a last-resort panic guard so
// a handler panic becomes INTERNAL instead of crashing the process.
func (p *Peer) callUnary(ctx context.Context, h pipeline.Handler, env *message.Envelope, info pipeline.CallInfo) (resp *message.Envelope, err error) {
	defer func() {
		if r := recover(); r != nil {
			logger := p.logger
			if logger == nil {
				logger = slog.Default()
			}
			logger.Error("argos: recovered peer handler panic",
				"service", info.Service, "method", info.Method, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			resp, err = nil, errors.New(errors.CodeInternal, "internal error").WithDomain(errors.DomainFramework)
		}
	}()
	return h(ctx, env)
}

// wireErr sanitizes errors sent to the remote peer unless exposeInternal is set.
func (p *Peer) wireErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if p.exposeInternal {
		return err
	}
	pub := errors.Sanitize(err)
	if errors.IsOpaque(pub.Code) {
		logger := p.logger
		if logger == nil {
			logger = slog.Default()
		}
		ci, _ := pipeline.CallInfoFromContext(ctx)
		logger.Error("argos: internal error returned to peer",
			"service", ci.Service, "method", ci.Method, "code", pub.Code.String(), "error", err.Error())
	}
	return pub
}
