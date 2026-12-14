// Package client implements the Argos Client with explicit separation between
// outer Logical Call interceptors and inner Per-Attempt interceptors + Selector feedback.
package client

import (
	"context"
	"io"
	"maps"
	"net/url"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/telemetry"
	"github.com/argos-io/argos/core/transport"
)

// Option configures a Client.
type Option func(*Client)

// WithTarget sets the logical target service address/name passed to Selector.
func WithTarget(target string) Option {
	return func(c *Client) { c.target = target }
}

// WithTransport sets the underlying ClientTransport.
func WithTransport(tr transport.ClientTransport) Option {
	return func(c *Client) { c.transport = tr }
}

// WithProtocol sets the Protocol (Codec + Framer + Handshaker + ControlHandler).
func WithProtocol(p protocol.Protocol) Option {
	return func(c *Client) { c.protocol = p }
}

// WithSelector sets the naming.Selector (Registry -> Router -> LoadBalancer).
func WithSelector(sel *naming.Selector) Option {
	return func(c *Client) { c.selector = sel }
}

// WithContracts sets an optional OperationLookup for looking up IR hints (e.g. idempotent).
func WithContracts(lookup contract.OperationLookup) Option {
	return func(c *Client) { c.contracts = lookup }
}

// WithLogicalInterceptors appends outer interceptors run once per logical Call/Invoke.
func WithLogicalInterceptors(ints ...pipeline.Interceptor) Option {
	return func(c *Client) { c.logicalInts = append(c.logicalInts, ints...) }
}

// WithAttemptInterceptors appends inner interceptors run on each individual network attempt.
func WithAttemptInterceptors(ints ...pipeline.Interceptor) Option {
	return func(c *Client) { c.attemptInts = append(c.attemptInts, ints...) }
}

// WithTelemetry sets the Client telemetry provider.
func WithTelemetry(tp telemetry.Provider) Option {
	return func(c *Client) {
		if tp != nil {
			c.telemetry = tp
		}
	}
}

// CallOption customizes a single outbound Call or Invoke.
type CallOption func(*callConfig)

type callConfig struct {
	meta       message.Metadata
	idempotent *bool
	pattern    message.Pattern
}

// WithMeta attaches outbound Metadata headers to the call.
func WithMeta(meta message.Metadata) CallOption {
	return func(cc *callConfig) {
		if len(meta) == 0 {
			return
		}
		if cc.meta == nil {
			cc.meta = make(message.Metadata)
		}
		for k, vals := range meta {
			cc.meta.Set(k, vals...)
		}
	}
}

// WithIdempotent explicitly marks whether this call is safe for automatic retries.
func WithIdempotent(v bool) CallOption {
	return func(cc *callConfig) { cc.idempotent = &v }
}

// WithPattern sets the message exchange pattern (defaults to PatternUnary).
func WithPattern(p message.Pattern) CallOption {
	return func(cc *callConfig) { cc.pattern = p }
}

type idempotentContextKey struct{}

// ContextWithIdempotent records call idempotency inside ctx for Logical Call retry interceptors.
func ContextWithIdempotent(ctx context.Context, idempotent bool) context.Context {
	return context.WithValue(ctx, idempotentContextKey{}, idempotent)
}

// IdempotentFromContext reads call idempotency from ctx.
func IdempotentFromContext(ctx context.Context) (bool, bool) {
	if ctx == nil {
		return false, false
	}
	v, ok := ctx.Value(idempotentContextKey{}).(bool)
	return v, ok
}

// Client executes typed and dynamic outbound requests through a two-tier interceptor pipeline.
type Client struct {
	target      string
	transport   transport.ClientTransport
	protocol    protocol.Protocol
	selector    *naming.Selector
	contracts   contract.OperationLookup
	logicalInts []pipeline.Interceptor
	attemptInts []pipeline.Interceptor
	telemetry   telemetry.Provider
}

// New constructs an isolated Client instance.
func New(opts ...Option) *Client {
	c := &Client{
		telemetry: telemetry.NoopProvider(nil),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Call performs a strongly-typed generic Unary RPC without reflection.
func Call[Req, Resp any](ctx context.Context, c *Client, service, method string, req *Req, opts ...CallOption) (*Resp, error) {
	if c == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "client cannot be nil")
	}
	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: service,
			Name:    method,
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return new(Req) },
		NewResponse: func() any { return new(Resp) },
	}
	if c.contracts != nil {
		if known, ok := c.contracts.LookupOperation(service, method); ok && known != nil {
			mergedOp := *known.Operation
			spec.Operation = &mergedOp
		}
	}

	env := &message.Envelope{
		Service: service,
		Method:  method,
		Pattern: message.PatternUnary,
		Meta:    make(message.Metadata),
		Body:    req,
	}
	respEnv, err := c.Invoke(ctx, env, spec, opts...)
	if err != nil {
		return nil, err
	}
	if respEnv == nil || respEnv.Body == nil {
		return new(Resp), nil
	}
	switch v := respEnv.Body.(type) {
	case *Resp:
		return v, nil
	case Resp:
		return &v, nil
	default:
		return nil, errors.Newf(errors.CodeInternal, "unexpected decoded response type %T", respEnv.Body)
	}
}

// InvokeDynamic sends a dynamic/untyped request (used by CLI, gateways, and Agent tool bridges).
func (c *Client) InvokeDynamic(ctx context.Context, service, method string, body any, opts ...CallOption) (*message.Envelope, error) {
	var spec *contract.OperationSpec
	if c.contracts != nil {
		spec, _ = c.contracts.LookupOperation(service, method)
	}
	if spec == nil {
		spec = &contract.OperationSpec{
			Operation: &contract.Operation{
				Service: service,
				Name:    method,
				Pattern: contract.PatternUnary,
			},
		}
	}
	env := &message.Envelope{
		Service: service,
		Method:  method,
		Pattern: message.PatternUnary,
		Meta:    make(message.Metadata),
		Body:    body,
	}
	return c.Invoke(ctx, env, spec, opts...)
}

// Invoke sends env through the Logical Call pipeline and Per-Attempt pipeline.
func (c *Client) Invoke(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, opts ...CallOption) (*message.Envelope, error) {
	if c == nil || c.transport == nil || c.protocol == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "client requires non-nil transport and protocol")
	}
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "envelope cannot be nil")
	}

	cc := &callConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(cc)
		}
	}
	if len(cc.meta) > 0 {
		env.Meta = message.EnsureMetadata(env.Meta)
		for k, vals := range cc.meta {
			env.Meta.Set(k, vals...)
		}
	}
	if cc.pattern != 0 {
		env.Pattern = cc.pattern
	}
	if env.Pattern == 0 {
		env.Pattern = message.PatternUnary
	}

	idempotent := false
	if spec != nil && spec.Operation != nil {
		idempotent = spec.Operation.Idempotent
	}
	if cc.idempotent != nil {
		idempotent = *cc.idempotent
	}
	ctx = ContextWithIdempotent(ctx, idempotent)

	attemptHandler := func(attemptCtx context.Context, attemptEnv *message.Envelope) (*message.Envelope, error) {
		return c.doSingleAttempt(attemptCtx, attemptEnv, spec)
	}
	innerWrapped := pipeline.ApplyUnary(attemptHandler, c.attemptInts...)
	outerWrapped := pipeline.ApplyUnary(innerWrapped, c.logicalInts...)
	return outerWrapped(ctx, env)
}

func (c *Client) doSingleAttempt(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec) (*message.Envelope, error) {
	ep, err := c.selector.Select(ctx, c.target, env.Meta)
	if err != nil {
		return nil, err
	}

	start := time.Now()
	reg := c.protocol.CodecRegistry()
	reqPkt, err := c.protocol.Codec().EncodeRequest(ctx, env, spec, reg)
	if err != nil {
		c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start), Err: err})
		return nil, err
	}

	head := streamHeadFromPacket(env, reqPkt)
	ps, err := c.openAttemptStreamWithHead(ctx, ep, head)
	if err != nil {
		c.selector.Report(naming.Feedback{
			Endpoint:  ep,
			Latency:   time.Since(start),
			Err:       err,
			Retryable: errors.IsRetryable(err),
		})
		return nil, err
	}
	defer ps.Close()

	var session message.SessionView
	if hs := c.protocol.Handshaker(); hs != nil {
		session, err = hs.ClientHandshake(ctx, ps)
		if err != nil {
			c.selector.Report(naming.Feedback{
				Endpoint:  ep,
				Latency:   time.Since(start),
				Err:       err,
				Retryable: errors.IsRetryable(err),
			})
			return nil, err
		}
	}

	if reqPkt.Attrs["http.no_body"] != "true" {
		if err := ps.WritePacket(ctx, reqPkt); err != nil {
			c.selector.Report(naming.Feedback{
				Endpoint:  ep,
				Latency:   time.Since(start),
				Err:       err,
				Retryable: true,
			})
			return nil, err
		}
	}
	if env.Pattern == message.PatternOneWay {
		_ = ps.CloseWrite()
		c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start)})
		return nil, nil
	}
	if env.Pattern == message.PatternUnary && !c.transport.IsSingleSession() && reqPkt.Attrs["argos.keep_open"] != "true" {
		_ = ps.CloseWrite()
	}

	for {
		respPkt, err := ps.ReadPacket(ctx)
		if err != nil {
			c.selector.Report(naming.Feedback{
				Endpoint:  ep,
				Latency:   time.Since(start),
				Err:       err,
				Retryable: errors.IsRetryable(err),
			})
			return nil, err
		}
		if ch := c.protocol.ControlHandler(); ch != nil {
			handled, ctrlErr := ch.HandleControl(ctx, ps, respPkt)
			if ctrlErr != nil {
				c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start), Err: ctrlErr})
				return nil, ctrlErr
			}
			if handled {
				continue
			}
		}

		respEnv, decErr := c.protocol.Codec().DecodeResponse(ctx, ps, respPkt, spec, reg)
		c.selector.Report(naming.Feedback{
			Endpoint:  ep,
			Latency:   time.Since(start),
			Err:       decErr,
			Retryable: errors.IsRetryable(decErr),
		})
		if decErr != nil {
			return nil, decErr
		}
		if respEnv != nil {
			respEnv.Session = session
		}
		return respEnv, nil
	}
}

// OpenStream opens a streaming pipeline.Stream through the Per-Attempt Endpoint selection.
func (c *Client) OpenStream(ctx context.Context, service, method string, meta message.Metadata, opts ...CallOption) (pipeline.Stream, error) {
	if c == nil || c.transport == nil || c.protocol == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "client requires non-nil transport and protocol")
	}
	cc := &callConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(cc)
		}
	}
	var spec *contract.OperationSpec
	if c.contracts != nil {
		spec, _ = c.contracts.LookupOperation(service, method)
	}
	mergedMeta := meta.Clone()
	if len(cc.meta) > 0 {
		mergedMeta = message.EnsureMetadata(mergedMeta)
		for k, vals := range cc.meta {
			mergedMeta.Set(k, vals...)
		}
	}
	pattern := message.PatternBidiStream
	if cc.pattern != 0 {
		pattern = cc.pattern
	} else if spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternServerStream {
		pattern = message.PatternServerStream
	}
	env := &message.Envelope{
		Service: service,
		Method:  method,
		Pattern: pattern,
		Meta:    mergedMeta,
	}
	ep, err := c.selector.Select(ctx, c.target, env.Meta)
	if err != nil {
		return nil, err
	}
	head := transport.StreamHead{
		Path:    env.FullMethod(),
		Headers: env.Meta.Clone(),
	}
	if spec != nil && spec.Operation != nil && spec.Operation.HTTP != nil {
		if spec.Operation.HTTP.Method != "" {
			head.Method = spec.Operation.HTTP.Method
		}
		if spec.Operation.HTTP.Path != "" {
			head.Path = spec.Operation.HTTP.Path
		}
	}
	if head.Method == "" {
		head.Method = "POST"
	}
	ps, err := c.openAttemptStreamWithHead(ctx, ep, head)
	if err != nil {
		return nil, err
	}
	var session message.SessionView
	if hs := c.protocol.Handshaker(); hs != nil {
		session, err = hs.ClientHandshake(ctx, ps)
		if err != nil {
			_ = ps.Close()
			return nil, err
		}
	}
	return &clientPipelineStream{
		ctx:     ctx,
		ps:      ps,
		codec:   c.protocol.Codec(),
		reg:     c.protocol.CodecRegistry(),
		spec:    spec,
		session: session,
	}, nil
}

func streamHeadFromPacket(env *message.Envelope, pkt *transport.Packet) transport.StreamHead {
	head := transport.StreamHead{
		Path:    env.FullMethod(),
		Headers: env.Meta.Clone(),
	}
	if pkt == nil {
		return head
	}
	if len(pkt.Headers) > 0 {
		head.Headers = message.EnsureMetadata(head.Headers)
		for k, vals := range pkt.Headers {
			head.Headers.Set(k, vals...)
		}
	}
	if len(pkt.Attrs) > 0 {
		head.Attrs = maps.Clone(pkt.Attrs)
		if m := pkt.Attrs["http.method"]; m != "" {
			head.Method = m
		}
		if p := pkt.Attrs["http.path"]; p != "" {
			head.Path = p
		}
		if q := pkt.Attrs["http.query"]; q != "" {
			if parsed, err := url.ParseQuery(q); err == nil {
				head.Query = parsed
			}
		}
	}
	return head
}

func (c *Client) openAttemptStreamWithHead(ctx context.Context, ep naming.Endpoint, head transport.StreamHead) (transport.PacketStream, error) {
	target := transport.Target{
		Address:  ep.Address,
		Network:  ep.Network,
		Metadata: ep.Metadata,
	}
	framer := c.protocol.NewFramer()
	if framer == nil {
		return c.transport.OpenPacketStream(ctx, target, head)
	}
	bs, err := c.transport.OpenByteStream(ctx, target, head)
	if err != nil {
		return nil, err
	}
	reg := c.protocol.CodecRegistry()
	return transport.Frame(bs, framer, reg.EffectiveMaxRecvSize(), reg.EffectiveMaxSendSize()), nil
}

type clientPipelineStream struct {
	ctx     context.Context
	ps      transport.PacketStream
	codec   codec.EnvelopeCodec
	reg     *codec.Registry
	spec    *contract.OperationSpec
	session message.SessionView
}

func (s *clientPipelineStream) Context() context.Context     { return s.ctx }
func (s *clientPipelineStream) Meta() message.Metadata       { return s.ps.Head().Headers }
func (s *clientPipelineStream) Session() message.SessionView { return s.session }
func (s *clientPipelineStream) CloseSend() error             { return s.ps.CloseWrite() }

func (s *clientPipelineStream) Send(msg *message.Envelope) error {
	pkt, err := s.codec.EncodeRequest(s.ctx, msg, s.spec, s.reg)
	if err != nil {
		return err
	}
	return s.ps.WritePacket(s.ctx, pkt)
}

func (s *clientPipelineStream) Recv() (*message.Envelope, error) {
	pkt, err := s.ps.ReadPacket(s.ctx)
	if err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, err
	}
	env, err := s.codec.DecodeResponse(s.ctx, s.ps, pkt, s.spec, s.reg)
	if err != nil {
		return nil, err
	}
	if env != nil {
		env.Session = s.session
	}
	return env, nil
}
