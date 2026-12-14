// Package server implements the Argos Server dispatching negotiated ByteStreams and
// PacketStreams through symmetric interceptors and lossless graceful draining.
package server

import (
	"context"
	stderrors "errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"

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

// WithInterceptors appends symmetric Unary/Stream interceptors.
func WithInterceptors(ints ...pipeline.Interceptor) Option {
	return func(s *Server) {
		s.interceptors = append(s.interceptors, ints...)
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
	contracts    *contract.Registry
	negotiator   *protocol.Negotiator
	transports   []transport.ServerTransport
	interceptors []pipeline.Interceptor
	telemetry    telemetry.Provider
	logger       *slog.Logger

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
	return s
}

// Contracts returns the Server's contract Registry (OperationLookup).
func (s *Server) Contracts() *contract.Registry { return s.contracts }

// Negotiator returns the Server's protocol Negotiator.
func (s *Server) Negotiator() *protocol.Negotiator { return s.negotiator }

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
	framer := proto.NewFramer()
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

	for {
		if s.draining.Load() {
			return
		}
		pkt, err := ps.ReadPacket(ctx)
		if err != nil {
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
		if decodeErr != nil {
			respPkt, encErr := proto.Codec().EncodeResponse(ctx, env, decodeErr, spec, reg)
			if encErr == nil {
				writeMu.Lock()
				_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
				writeMu.Unlock()
			}
			continue
		}
		env.Session = session

		fullMethod := env.Service + "/" + env.Method
		s.mu.RLock()
		unaryH, isUnary := s.unaryHandlers[fullMethod]
		streamH, isStream := s.streamHandlers[fullMethod]
		s.mu.RUnlock()

		// Stream handlers own the PacketStream until completion.
		if isStream || (spec != nil && isStreamingPattern(spec.Operation.Pattern)) {
			if !isStream {
				unimpl := errors.Newf(errors.CodeUnimplemented, "stream handler %s not found", fullMethod)
				respPkt, encErr := proto.Codec().EncodeResponse(ctx, env, unimpl, spec, reg)
				if encErr == nil {
					writeMu.Lock()
					_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
					writeMu.Unlock()
				}
				return
			}
			s.inFlight.Add(1)
			st := &serverPipelineStream{
				ctx:         ctx,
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
			wrapped := pipeline.ApplyStream(streamH, s.interceptors...)
			if streamErr := wrapped(ctx, st); streamErr != nil {
				respPkt, encErr := proto.Codec().EncodeResponse(ctx, env, streamErr, spec, reg)
				if encErr == nil {
					writeMu.Lock()
					_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
					writeMu.Unlock()
				}
			}
			s.inFlight.Done()
			return
		}

		if !isUnary {
			unimpl := errors.Newf(errors.CodeUnimplemented, "unary handler %s not found", fullMethod)
			respPkt, encErr := proto.Codec().EncodeResponse(ctx, env, unimpl, spec, reg)
			if encErr == nil {
				writeMu.Lock()
				_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
				writeMu.Unlock()
			}
			continue
		}

		corrID := pkt.Headers.Get(peer.HeaderCorrelationID)
		if corrID == "" && env != nil {
			corrID = env.Meta.Get(peer.HeaderCorrelationID)
		}
		s.inFlight.Add(1)
		connWg.Add(1)
		go func(reqEnv *message.Envelope, reqSpec *contract.OperationSpec, h pipeline.Handler, cid string) {
			defer s.inFlight.Done()
			defer connWg.Done()

			wrapped := pipeline.ApplyUnary(h, s.interceptors...)
			respEnv, respErr := wrapped(ctx, reqEnv)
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
			respPkt, encErr := proto.Codec().EncodeResponse(ctx, respEnv, respErr, reqSpec, reg)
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
			_ = writeResponsePacket(ctx, ps, respPkt, &headWritten)
			writeMu.Unlock()
		}(env, spec, unaryH, corrID)
	}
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
