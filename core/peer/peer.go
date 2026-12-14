// Package peer implements the symmetric bidirectional Peer abstraction capable of
// both handling inbound requests and invoking outbound requests over a shared PacketStream.
package peer

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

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
	return func(p *Peer) { p.contracts = reg }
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
		p.localPacket = append(p.localPacket, specs...)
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

// WithClassifier customizes correlation ID extraction for non-Argos protocols (e.g. JSON-RPC id).
func WithClassifier(fn Classifier) Option {
	return func(p *Peer) { p.classifier = fn }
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

	mu        sync.RWMutex
	session   message.SessionView
	nextSeq   atomic.Uint64
	writeMu   sync.Mutex
	inFlight  sync.WaitGroup
	readyOnce sync.Once
	readyCh   chan struct{}
	readyErr  error
}

// New creates a new symmetric Peer over ps using proto.
func New(ps transport.PacketStream, proto protocol.Protocol, opts ...Option) *Peer {
	p := &Peer{
		ps:            ps,
		proto:         proto,
		role:          RoleClient,
		contracts:     contract.NewRegistry(),
		handlers:      make(map[string]pipeline.Handler),
		inboundChain:  pipeline.NewFilterChain(),
		outboundChain: pipeline.NewFilterChain(),
		packetFilters: transport.NewPacketFilterChain(),
		correlator:    protocol.NewCorrelator[string](),
		classifier:    defaultClassifier,
		readyCh:       make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if len(p.localInbound) > 0 {
		p.inboundChain.Append(p.localInbound...)
	}
	if len(p.localOutbound) > 0 {
		p.outboundChain.Append(p.localOutbound...)
	}
	if len(p.localPacket) > 0 {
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
	return slices.Clone(p.localPacket)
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
		return errors.Wrap(errors.CodeAlreadyExists, "peer: failed to register contract", err)
	}
	p.mu.Lock()
	p.handlers[spec.Operation.FullMethod()] = h
	p.mu.Unlock()
	return nil
}

// Session returns the negotiated SessionView once handshake completes (may be nil).
func (p *Peer) Session() message.SessionView {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.session
}

// Run performs optional protocol handshake and processes inbound requests & correlated responses
// until ctx cancels or ps closes/errors.
func (p *Peer) Run(ctx context.Context) error {
	if p.ps == nil || p.proto == nil {
		err := errors.New(errors.CodeInvalidArgument, "peer requires non-nil PacketStream and Protocol")
		p.markReady(err)
		return err
	}

	p.ps = p.packetFilters.WrapPacketStream(p.ps, p.proto.Name(), "", "")

	if hs := p.proto.Handshaker(); hs != nil {
		var (
			sess message.SessionView
			err  error
		)
		if p.role == RoleServer {
			sess, err = hs.ServerHandshake(ctx, p.ps)
		} else {
			sess, err = hs.ClientHandshake(ctx, p.ps)
		}
		if err != nil {
			p.markReady(err)
			p.correlator.Close(err)
			return err
		}
		p.mu.Lock()
		p.session = sess
		p.mu.Unlock()
	}
	p.markReady(nil)

	defer func() {
		p.inFlight.Wait()
	}()

	for {
		pkt, err := p.ps.ReadPacket(ctx)
		if err != nil {
			p.correlator.Close(err)
			if err == io.EOF || errors.CodeOf(err) == errors.CodeCanceled {
				return nil
			}
			return err
		}

		if ch := p.proto.ControlHandler(); ch != nil {
			handled, err := ch.HandleControl(ctx, p.ps, pkt)
			if err != nil {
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

		p.inFlight.Add(1)
		go func(inPkt *transport.Packet, id string) {
			defer p.inFlight.Done()
			p.handleInboundPacket(ctx, inPkt, id)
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

	base := func(callCtx context.Context, reqEnv *message.Envelope) (*message.Envelope, error) {
		if reqEnv.Meta == nil {
			reqEnv.Meta = make(message.Metadata)
		}
		if reqEnv.Pattern == message.PatternOneWay {
			pkt, err := p.proto.Codec().EncodeRequest(callCtx, reqEnv, spec, p.proto.CodecRegistry())
			if err != nil {
				return nil, err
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

		corrID := reqEnv.Meta.Get(HeaderCorrelationID)
		if corrID == "" {
			corrID = fmt.Sprintf("p-%d", p.nextSeq.Add(1))
			reqEnv.Meta.Set(HeaderCorrelationID, corrID)
		}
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
		respEnv, err := p.proto.Codec().DecodeResponse(callCtx, p.ps, respPkt, spec, p.proto.CodecRegistry())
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

func (p *Peer) handleInboundPacket(ctx context.Context, pkt *transport.Packet, corrID string) {
	reg := p.proto.CodecRegistry()
	sess := p.Session()
	env, spec, decodeErr := p.proto.Codec().DecodeRequest(ctx, p.ps, pkt, p.contracts, reg)
	if env == nil {
		env = &message.Envelope{Meta: message.Metadata{}}
		if len(pkt.Headers) > 0 {
			env.Meta = pkt.Headers.Clone()
		}
		if spec != nil && spec.Operation != nil {
			env.Service = spec.Operation.Service
			env.Method = spec.Operation.Name
			env.Pattern = pipeline.MessagePattern(spec.Operation.Pattern)
		}
	}
	env.Session = sess
	callInfo := p.buildCallInfo(pipeline.StagePeerInbound, env, spec, sess)
	callCtx := pipeline.WithCallInfo(ctx, callInfo)

	if decodeErr != nil {
		wrapped := p.inboundChain.WrapUnary(callInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, decodeErr
		})
		respEnv, outErr := wrapped(callCtx, env)
		if outErr == nil && respEnv == nil {
			outErr = decodeErr
		}
		if env.Pattern == message.PatternOneWay {
			return
		}
		if respEnv == nil {
			respEnv = env
		}
		p.sendResponse(callCtx, respEnv, outErr, spec, corrID)
		return
	}

	p.mu.RLock()
	h, ok := p.handlers[env.Service+"/"+env.Method]
	p.mu.RUnlock()
	if !ok {
		unimpl := errors.Newf(errors.CodeUnimplemented, "method %s not registered on peer", env.FullMethod())
		wrapped := p.inboundChain.WrapUnary(callInfo, func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, unimpl
		})
		respEnv, outErr := wrapped(callCtx, env)
		if outErr == nil && respEnv == nil {
			outErr = unimpl
		}
		if env.Pattern == message.PatternOneWay {
			return
		}
		if respEnv == nil {
			respEnv = env
		}
		p.sendResponse(callCtx, respEnv, outErr, spec, corrID)
		return
	}

	wrapped := p.inboundChain.WrapUnary(callInfo, h)
	respEnv, respErr := wrapped(callCtx, env)
	if env.Pattern == message.PatternOneWay {
		return
	}
	p.sendResponse(callCtx, respEnv, respErr, spec, corrID)
}

func (p *Peer) buildCallInfo(stage pipeline.Stage, env *message.Envelope, spec *contract.OperationSpec, sess message.SessionView) pipeline.CallInfo {
	info := pipeline.CallInfo{
		Stage:    stage,
		Protocol: p.proto.Name(),
		Session:  sess,
	}
	if sess != nil {
		info.PeerAddr = sess.RemoteAddr()
		info.LocalAddr = sess.LocalAddr()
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

func (p *Peer) sendResponse(ctx context.Context, respEnv *message.Envelope, respErr error, spec *contract.OperationSpec, corrID string) {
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
	pkt, err := p.proto.Codec().EncodeResponse(ctx, respEnv, respErr, spec, p.proto.CodecRegistry())
	if err != nil {
		return
	}
	if pkt.Headers == nil {
		pkt.Headers = make(message.Metadata)
	}
	if corrID != "" {
		pkt.Headers.Set(HeaderCorrelationID, corrID)
	}
	pkt.Headers.Set(HeaderFrameKind, KindResponse)
	_ = p.writePacket(ctx, pkt)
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
