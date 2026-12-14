// Package server implements the Argos Server dispatching negotiated ByteStreams and
// PacketStreams through symmetric interceptors and lossless graceful draining.
package server

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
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
		s.transports = append(s.transports, trs...)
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
		s.localPacketSpecs = append(s.localPacketSpecs, specs...)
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

	draining atomic.Bool
	inFlight sync.WaitGroup
	serveWg  sync.WaitGroup
}

// New constructs an isolated Server instance.
func New(opts ...Option) *Server {
	s := &Server{
		contracts:      contract.NewRegistry(),
		negotiator:     protocol.NewNegotiator(),
		filterChain:    pipeline.NewFilterChain(),
		packetFilters:  transport.NewPacketFilterChain(),
		telemetry:      telemetry.NoopProvider(nil),
		logger:         slog.Default(),
		unaryHandlers:  make(map[string]pipeline.Handler),
		streamHandlers: make(map[string]pipeline.StreamHandler),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if len(s.localSpecs) > 0 {
		s.filterChain.Append(s.localSpecs...)
	}
	if len(s.localPacketSpecs) > 0 {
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
	return slices.Clone(s.localPacketSpecs)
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
	if op.Pattern == "" {
		op.Pattern = contract.PatternUnary
	}
	spec := &contract.OperationSpec{
		Operation:   op,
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
			return nil, errors.Newf(errors.CodeInvalidArgument, "unexpected request body type %T for %s", env.Body, op.FullMethod())
		}
		resp, err := fn(ctx, typedReq)
		if err != nil {
			return nil, err
		}
		return &message.Envelope{
			Service: op.Service,
			Method:  op.Name,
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
		return errors.Wrap(errors.CodeAlreadyExists, "failed to register unary contract", err)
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
		return errors.Wrap(errors.CodeAlreadyExists, "failed to register stream contract", err)
	}
	s.mu.Lock()
	s.streamHandlers[spec.Operation.FullMethod()] = h
	s.mu.Unlock()
	return nil
}

// Serve runs all configured ServerTransports until ctx cancels or transports stop.
func (s *Server) Serve(ctx context.Context) error {
	if len(s.transports) == 0 {
		return nil
	}
	errCh := make(chan error, len(s.transports)*2)
	for _, tr := range s.transports {
		t := tr
		s.serveWg.Add(1)
		go func() {
			defer s.serveWg.Done()
			err := t.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
				s.handleByteStream(sCtx, bs)
			})
			if err != nil && errors.CodeOf(err) != errors.CodeUnimplemented && !stderrors.Is(err, context.Canceled) {
				errCh <- err
			}
		}()

		s.serveWg.Add(1)
		go func() {
			defer s.serveWg.Done()
			err := t.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
				s.handlePacketStreamEntry(sCtx, ps)
			})
			if err != nil && errors.CodeOf(err) != errors.CodeUnimplemented && !stderrors.Is(err, context.Canceled) {
				errCh <- err
			}
		}()
	}

	s.serveWg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

// Drain marks the server as draining, closes all ServerTransports to stop new accepts,
// and waits for all in-flight operations to finish or ctx to expire.
func (s *Server) Drain(ctx context.Context) error {
	s.draining.Store(true)
	for _, tr := range s.transports {
		_ = tr.Close(ctx)
	}

	done := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		s.serveWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return errors.Wrap(errors.CodeDeadlineExceeded, "server drain timed out with in-flight work remaining", ctx.Err())
	}
}

func (s *Server) handleByteStream(ctx context.Context, bs transport.ByteStream) {
	if bs == nil {
		return
	}
	defer bs.Close()

	proto, peekedBS, err := s.negotiator.MatchByteStream(bs, 64)
	if err != nil {
		_ = bs.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{"status": "501"}})
		return
	}
	var framer transport.Framer
	if hfp, ok := proto.(protocol.HeadFramerProvider); ok {
		framer = hfp.NewFramerForHead(peekedBS.Head())
	} else {
		framer = proto.NewFramer()
	}
	if framer == nil {
		return
	}
	reg := proto.CodecRegistry()
	ps := transport.Frame(peekedBS, framer, reg.EffectiveMaxRecvSize(), reg.EffectiveMaxSendSize())
	s.servePacketStream(ctx, proto, ps)
}

func (s *Server) handlePacketStreamEntry(ctx context.Context, ps transport.PacketStream) {
	if ps == nil {
		return
	}
	defer ps.Close()

	proto, err := s.negotiator.MatchPacketStream(ps)
	if err != nil {
		return
	}
	s.servePacketStream(ctx, proto, ps)
}

func (s *Server) servePacketStream(ctx context.Context, proto protocol.Protocol, ps transport.PacketStream) {
	headPeer, headLocal := headAddrs(ps.Head())
	ps = s.packetFilters.WrapPacketStream(ps, proto.Name(), headPeer, headLocal)
	ctx = transport.WithStreamHead(ctx, ps.Head())

	var session message.SessionView
	if hs := proto.Handshaker(); hs != nil {
		var err error
		session, err = hs.ServerHandshake(ctx, ps)
		if err != nil {
			return
		}
	}

	var connWg sync.WaitGroup
	var writeMu sync.Mutex
	var headWritten bool
	defer connWg.Wait()

	dispatchError := func(errCtx context.Context, info pipeline.CallInfo, reqEnv *message.Envelope, reqSpec *contract.OperationSpec, rawErr error, cid string, reg *codec.Registry) {
		term := func(context.Context, *message.Envelope) (*message.Envelope, error) {
			return nil, rawErr
		}
		wrapped := s.filterChain.WrapUnary(info, term)
		respEnv, outErr := wrapped(errCtx, reqEnv)
		if outErr == nil && respEnv == nil {
			outErr = rawErr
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
		respPkt, encErr := proto.Codec().EncodeResponse(errCtx, encTarget, outErr, reqSpec, reg)
		if encErr == nil {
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
		if sf, ok := proto.Codec().(codec.StreamFinalizer); ok {
			writeMu.Lock()
			hw := headWritten
			writeMu.Unlock()
			endPkt, encErr := sf.EncodeStreamEnd(streamCtx, ps, hw, streamErr, reqSpec, reg)
			if encErr == nil && endPkt != nil {
				writeMu.Lock()
				_ = writeResponsePacket(streamCtx, ps, endPkt, &headWritten)
				writeMu.Unlock()
			}
			return
		}
		if streamErr != nil {
			respPkt, encErr := proto.Codec().EncodeResponse(streamCtx, reqEnv, streamErr, reqSpec, reg)
			if encErr == nil {
				writeMu.Lock()
				_ = writeResponsePacket(streamCtx, ps, respPkt, &headWritten)
				writeMu.Unlock()
			}
		}
	}

	// Head-driven protocols (gRPC, Connect) resolve streaming metadata from StreamHead before
	// waiting for request body frames (allowing 0-message ClientStream and server-sends-first BidiStream).
	if shr, ok := proto.Codec().(codec.StreamHeadResolver); ok {
		reg := proto.CodecRegistry()
		headEnv, headSpec, headErr := shr.ResolveStreamHead(ctx, ps, s.contracts, reg)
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
		if headSpec != nil && isStreamingPattern(headSpec.Operation.Pattern) {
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

			s.inFlight.Add(1)
			st := &serverPipelineStream{
				ctx:         callCtx,
				ps:          ps,
				codec:       proto.Codec(),
				contracts:   s.contracts,
				reg:         reg,
				spec:        headSpec,
				session:     session,
				first:       nil,
				writeMu:     &writeMu,
				headWritten: &headWritten,
			}
			wrapped := s.filterChain.WrapStream(callInfo, streamH)
			streamErr := wrapped(callCtx, st)
			finalizeStream(callCtx, streamErr, headEnv, headSpec, reg)
			s.inFlight.Done()
			return
		}
	}

	for {
		if s.draining.Load() {
			return
		}
		pkt, err := ps.ReadPacket(ctx)
		if err != nil {
			var ae *errors.Error
			if err != io.EOF && !stderrors.Is(err, context.Canceled) && stderrors.As(err, &ae) && ae.Code != errors.CodeCanceled && ae.Code != errors.CodeUnavailable {
				reqEnv := &message.Envelope{
					Service: ps.Head().Path,
					Meta:    ps.Head().Headers.Clone(),
				}
				respPkt, encErr := proto.Codec().EncodeResponse(ctx, reqEnv, ae, nil, proto.CodecRegistry())
				if encErr == nil {
					writeMu.Lock()
					_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
					writeMu.Unlock()
				}
			}
			return
		}
		if ch := proto.ControlHandler(); ch != nil {
			handled, err := ch.HandleControl(ctx, ps, pkt)
			if err != nil {
				return
			}
			if handled {
				continue
			}
		}

		reg := proto.CodecRegistry()
		env, spec, decodeErr := proto.Codec().DecodeRequest(ctx, ps, pkt, s.contracts, reg)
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
		env.Session = session
		callInfo := buildServerCallInfo(proto.Name(), env, spec, session, ps)
		callCtx := pipeline.WithCallInfo(ctx, callInfo)

		corrID := pkt.Headers.Get(peer.HeaderCorrelationID)
		if corrID == "" && env != nil {
			corrID = env.Meta.Get(peer.HeaderCorrelationID)
		}

		if decodeErr != nil {
			dispatchError(callCtx, callInfo, env, spec, decodeErr, corrID, reg)
			continue
		}

		fullMethod := env.Service + "/" + env.Method
		s.mu.RLock()
		unaryH, isUnary := s.unaryHandlers[fullMethod]
		streamH, isStream := s.streamHandlers[fullMethod]
		s.mu.RUnlock()

		// Stream handlers own the PacketStream until completion.
		if isStream || (spec != nil && isStreamingPattern(spec.Operation.Pattern)) {
			if !isStream {
				unimpl := errors.Newf(errors.CodeUnimplemented, "stream handler %s not found", fullMethod)
				dispatchError(callCtx, callInfo, env, spec, unimpl, corrID, reg)
				return
			}
			streamCtx, cancelDl := applyDeadlineMeta(callCtx, env.Meta)
			s.inFlight.Add(1)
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
			}
			wrapped := s.filterChain.WrapStream(callInfo, streamH)
			streamErr := wrapped(streamCtx, st)
			finalizeStream(streamCtx, streamErr, env, spec, reg)
			cancelDl()
			s.inFlight.Done()
			return
		}

		if !isUnary {
			unimpl := errors.Newf(errors.CodeUnimplemented, "unary handler %s not found", fullMethod)
			dispatchError(callCtx, callInfo, env, spec, unimpl, corrID, reg)
			continue
		}

		s.inFlight.Add(1)
		connWg.Add(1)
		go func(reqCtx context.Context, info pipeline.CallInfo, reqEnv *message.Envelope, reqSpec *contract.OperationSpec, h pipeline.Handler, cid string) {
			defer s.inFlight.Done()
			defer connWg.Done()

			dlCtx, cancelDl := applyDeadlineMeta(reqCtx, reqEnv.Meta)
			defer cancelDl()

			wrapped := s.filterChain.WrapUnary(info, h)
			respEnv, respErr := wrapped(dlCtx, reqEnv)
			if reqEnv.Pattern == message.PatternOneWay {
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
			respPkt, encErr := proto.Codec().EncodeResponse(dlCtx, respEnv, respErr, reqSpec, reg)
			if encErr != nil {
				return
			}
			if cid != "" {
				if respPkt.Headers == nil {
					respPkt.Headers = make(message.Metadata)
				}
				respPkt.Headers.Set(peer.HeaderCorrelationID, cid)
				respPkt.Headers.Set(peer.HeaderFrameKind, peer.KindResponse)
			}
			writeMu.Lock()
			_ = writeResponsePacket(dlCtx, ps, respPkt, &headWritten)
			writeMu.Unlock()
		}(callCtx, callInfo, env, spec, unaryH, corrID)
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
	return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
}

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
}

func (s *serverPipelineStream) Context() context.Context     { return s.ctx }
func (s *serverPipelineStream) Meta() message.Metadata       { return s.ps.Head().Headers }
func (s *serverPipelineStream) Session() message.SessionView { return s.session }
func (s *serverPipelineStream) CloseSend() error             { return s.ps.CloseWrite() }

func (s *serverPipelineStream) Recv() (*message.Envelope, error) {
	if s.first != nil {
		env := s.first
		s.first = nil
		return env, nil
	}
	pkt, err := s.ps.ReadPacket(s.ctx)
	if err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, err
	}
	env, _, err := s.codec.DecodeRequest(s.ctx, s.ps, pkt, s.contracts, s.reg)
	if err != nil {
		return nil, err
	}
	env.Session = s.session
	return env, nil
}

func (s *serverPipelineStream) Send(msg *message.Envelope) error {
	pkt, err := s.codec.EncodeResponse(s.ctx, msg, nil, s.spec, s.reg)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writeResponsePacket(s.ctx, s.ps, pkt, s.headWritten)
}
