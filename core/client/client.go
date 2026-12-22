// Package client implements the Argos Client with explicit separation between
// outer Logical Call interceptors and inner Per-Attempt interceptors + Selector feedback.
package client

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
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
	return func(c *Client) {
		for _, ic := range ints {
			if ic == nil {
				continue
			}
			c.localLogical = append(c.localLogical, pipeline.FilterSpec{
				Name:        fmt.Sprintf("inline-logical-%d", len(c.localLogical)),
				Priority:    pipeline.PriorityBusiness,
				Stages:      []pipeline.Stage{pipeline.StageClientLogical},
				Interceptor: ic,
			})
		}
	}
}

// WithAttemptInterceptors appends inner interceptors run on each individual network attempt.
func WithAttemptInterceptors(ints ...pipeline.Interceptor) Option {
	return func(c *Client) {
		for _, ic := range ints {
			if ic == nil {
				continue
			}
			c.localAttempt = append(c.localAttempt, pipeline.FilterSpec{
				Name:        fmt.Sprintf("inline-attempt-%d", len(c.localAttempt)),
				Priority:    pipeline.PriorityBusiness,
				Stages:      []pipeline.Stage{pipeline.StageClientAttempt},
				Interceptor: ic,
			})
		}
	}
}

// WithLogicalFilters attaches FilterSpecs for the outer Client Logical Call stage.
func WithLogicalFilters(specs ...pipeline.FilterSpec) Option {
	return func(c *Client) {
		for _, sp := range specs {
			if len(sp.Stages) == 0 {
				sp.Stages = []pipeline.Stage{pipeline.StageClientLogical}
			}
			c.localLogical = append(c.localLogical, sp.Clone())
		}
	}
}

// WithAttemptFilters attaches FilterSpecs for the inner Client Per-Attempt stage.
func WithAttemptFilters(specs ...pipeline.FilterSpec) Option {
	return func(c *Client) {
		for _, sp := range specs {
			if len(sp.Stages) == 0 {
				sp.Stages = []pipeline.Stage{pipeline.StageClientAttempt}
			}
			c.localAttempt = append(c.localAttempt, sp.Clone())
		}
	}
}

// WithLogicalFilterChain supplies an external atomic FilterChain for the Logical Call stage.
func WithLogicalFilterChain(chain *pipeline.FilterChain) Option {
	return func(c *Client) {
		if chain != nil {
			c.logicalChain = chain
		}
	}
}

// WithAttemptFilterChain supplies an external atomic FilterChain for the Per-Attempt stage.
func WithAttemptFilterChain(chain *pipeline.FilterChain) Option {
	return func(c *Client) {
		if chain != nil {
			c.attemptChain = chain
		}
	}
}

// WithPacketFilters attaches optional low-level PacketFilterSpecs to this Client.
func WithPacketFilters(specs ...transport.PacketFilterSpec) Option {
	return func(c *Client) {
		for _, sp := range specs {
			c.localPacket = append(c.localPacket, sp.Clone())
		}
	}
}

// WithPacketFilterChain supplies an external atomic PacketFilterChain to this Client.
func WithPacketFilterChain(chain *transport.PacketFilterChain) Option {
	return func(c *Client) {
		if chain != nil {
			c.packetFilters = chain
		}
	}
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

// WithStreamSpec supplies generated operation metadata when no registry entry exists.
func WithStreamSpec(spec *contract.OperationSpec) CallOption {
	return func(cc *callConfig) { cc.streamSpec = spec }
}

type callConfig struct {
	streamSpec *contract.OperationSpec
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
	target        string
	transport     transport.ClientTransport
	protocol      protocol.Protocol
	selector      *naming.Selector
	contracts     contract.OperationLookup
	logicalChain  *pipeline.FilterChain
	attemptChain  *pipeline.FilterChain
	packetFilters *transport.PacketFilterChain
	localLogical  []pipeline.FilterSpec
	localAttempt  []pipeline.FilterSpec
	localPacket   []transport.PacketFilterSpec
	telemetry     telemetry.Provider
}

// New constructs an isolated Client instance.
func New(opts ...Option) *Client {
	c := &Client{
		telemetry:     telemetry.NoopProvider(nil),
		logicalChain:  pipeline.NewFilterChain(),
		attemptChain:  pipeline.NewFilterChain(),
		packetFilters: transport.NewPacketFilterChain(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if len(c.localLogical) > 0 {
		sort.SliceStable(c.localLogical, func(i, j int) bool { return c.localLogical[i].Priority < c.localLogical[j].Priority })
		c.logicalChain.Append(c.localLogical...)
	}
	if len(c.localAttempt) > 0 {
		sort.SliceStable(c.localAttempt, func(i, j int) bool { return c.localAttempt[i].Priority < c.localAttempt[j].Priority })
		c.attemptChain.Append(c.localAttempt...)
	}
	if len(c.localPacket) > 0 {
		sort.SliceStable(c.localPacket, func(i, j int) bool { return c.localPacket[i].Priority < c.localPacket[j].Priority })
		c.packetFilters.Append(c.localPacket...)
	}
	return c
}

// Close releases the selector watches and transport owned by the caller.
// Do not call it on clients borrowing resources still in use elsewhere.
func (c *Client) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	_ = c.selector.Close()
	if c.transport != nil {
		if err := c.transport.Close(ctx); err != nil {
			return errors.From(err)
		}
	}
	return nil
}

// LogicalFilterChain returns the Client's outer Logical Call FilterChain.
func (c *Client) LogicalFilterChain() *pipeline.FilterChain { return c.logicalChain }

// AttemptFilterChain returns the Client's inner Per-Attempt FilterChain.
func (c *Client) AttemptFilterChain() *pipeline.FilterChain { return c.attemptChain }

// PacketFilterChain returns the Client's optional low-level PacketFilterChain.
func (c *Client) PacketFilterChain() *transport.PacketFilterChain { return c.packetFilters }

// LocalLogicalFilters returns a copy of Logical Call filters added directly via Client options.
func (c *Client) LocalLogicalFilters() []pipeline.FilterSpec {
	out := make([]pipeline.FilterSpec, len(c.localLogical))
	for i, sp := range c.localLogical {
		out[i] = sp.Clone()
	}
	return out
}

// LocalAttemptFilters returns a copy of Per-Attempt filters added directly via Client options.
func (c *Client) LocalAttemptFilters() []pipeline.FilterSpec {
	out := make([]pipeline.FilterSpec, len(c.localAttempt))
	for i, sp := range c.localAttempt {
		out[i] = sp.Clone()
	}
	return out
}

// LocalPacketFilters returns a copy of PacketFilters added directly via Client options.
func (c *Client) LocalPacketFilters() []transport.PacketFilterSpec {
	out := make([]transport.PacketFilterSpec, len(c.localPacket))
	for i, sp := range c.localPacket {
		out[i] = sp.Clone()
	}
	return out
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
		if known, ok := c.contracts.LookupOperation(service, method); ok && known != nil && known.Operation != nil {
			spec.Operation = known.Operation.Clone()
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
	env = env.Clone()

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
	if spec == nil && c.contracts != nil && env.Service != "" && env.Method != "" {
		spec, _ = c.contracts.LookupOperation(env.Service, env.Method)
	}

	idempotent := false
	if spec != nil && spec.Operation != nil {
		idempotent = spec.Operation.Idempotent
	}
	if cc.idempotent != nil {
		idempotent = *cc.idempotent
	}
	ctx = ContextWithIdempotent(ctx, idempotent)

	logicalInfo := buildClientCallInfo(pipeline.StageClientLogical, c.protocol.Name(), env, spec, nil, 0)
	logicalCtx := pipeline.WithCallInfo(ctx, logicalInfo)

	var attemptCounter atomic.Int32
	attemptEntry := func(attemptCtx context.Context, attemptEnv *message.Envelope) (*message.Envelope, error) {
		n := int(attemptCounter.Add(1))
		attemptEnv = attemptEnv.Clone()
		if attemptEnv != nil && attemptEnv.Meta.Get(message.MetaDeadline) != "" {
			if dl, hasDL := attemptCtx.Deadline(); hasDL {
				rem := time.Until(dl).Milliseconds()
				if rem <= 0 {
					return nil, errors.From(context.DeadlineExceeded)
				}
				attemptEnv.Meta = message.EnsureMetadata(attemptEnv.Meta)
				attemptEnv.Meta.Set(message.MetaDeadline, strconv.FormatInt(rem, 10))
			}
		}
		var reqMeta message.Metadata
		if attemptEnv != nil {
			reqMeta = attemptEnv.Meta
		}
		ep, err := c.selector.Select(attemptCtx, c.target, reqMeta)
		if err != nil {
			return nil, err
		}
		epCopy := ep.Clone()
		attemptInfo := buildClientCallInfo(pipeline.StageClientAttempt, c.protocol.Name(), attemptEnv, spec, &epCopy, n)
		attemptCtx = pipeline.WithCallInfo(attemptCtx, attemptInfo)

		attemptExec := func(execCtx context.Context, execEnv *message.Envelope) (*message.Envelope, error) {
			return c.doSingleAttemptWithEndpoint(execCtx, execEnv, spec, ep)
		}
		wrappedAttempt := c.attemptChain.WrapUnary(attemptInfo, attemptExec)
		return wrappedAttempt(attemptCtx, attemptEnv)
	}

	outerWrapped := c.logicalChain.WrapUnary(logicalInfo, attemptEntry)
	return outerWrapped(logicalCtx, env)
}

type clientLockedWriteStream struct {
	transport.PacketStream
	mu *sync.Mutex
}

func (s *clientLockedWriteStream) WriteHead(ctx context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteHead(ctx, head)
}

func (s *clientLockedWriteStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WritePacket(ctx, pkt)
}

func (s *clientLockedWriteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.WriteTrailers(trailers)
}

func (s *clientLockedWriteStream) CloseWrite() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.PacketStream.CloseWrite()
}

func (c *Client) doSingleAttemptWithEndpoint(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, ep naming.Endpoint) (*message.Envelope, error) {
	start := time.Now()
	if env != nil && env.Meta.Get(message.MetaDeadline) != "" {
		if dl, hasDL := ctx.Deadline(); hasDL {
			rem := time.Until(dl).Milliseconds()
			if rem <= 0 {
				err := errors.From(context.DeadlineExceeded)
				c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start), Err: err})
				return nil, err
			}
			env = env.Clone()
			env.Meta = message.EnsureMetadata(env.Meta)
			env.Meta.Set(message.MetaDeadline, strconv.FormatInt(rem, 10))
		}
	}
	reg := c.protocol.CodecRegistry()
	reqPkt, err := c.protocol.Codec().EncodeRequest(ctx, env, spec, reg)
	if err != nil {
		c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start), Err: err})
		return nil, err
	}
	if reqPkt == nil {
		reqPkt = &transport.Packet{}
	}

	head := streamHeadFromPacket(env, reqPkt)
	ps, err := c.openAttemptStreamWithHead(ctx, ep, head)
	if err != nil {
		err = ctxAwareErr(ctx, err)
		c.selector.Report(naming.Feedback{
			Endpoint:  ep,
			Latency:   time.Since(start),
			Err:       err,
			Retryable: errors.IsRetryable(err),
		})
		return nil, err
	}
	defer ps.Close()
	// Framed ByteStreams block in the transport reader without observing ctx;
	// closing the per-attempt stream on cancellation unblocks Read/Write so
	// client deadlines are honored even against a silent server.
	stopCancelWatch := context.AfterFunc(ctx, func() { _ = ps.Close() })
	defer stopCancelWatch()

	var session message.SessionView
	if hs := c.protocol.Handshaker(); hs != nil {
		session, err = hs.ClientHandshake(ctx, ps)
		if err != nil {
			err = ctxAwareErr(ctx, err)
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
			if !(env.Pattern != message.PatternOneWay && ctx.Err() == nil && transport.HasEarlyResponse(ps)) {
				err = ctxAwareErr(ctx, err)
				c.selector.Report(naming.Feedback{
					Endpoint:  ep,
					Latency:   time.Since(start),
					Err:       err,
					Retryable: errors.IsRetryable(err),
				})
				return nil, err
			}
		}
	}
	if env.Pattern == message.PatternOneWay {
		if !c.transport.IsSingleSession() && reqPkt.Attrs["argos.keep_open"] != "true" {
			_ = ps.CloseWrite()
		}
		c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start)})
		return nil, nil
	}
	if env.Pattern == message.PatternUnary && !c.transport.IsSingleSession() && reqPkt.Attrs["argos.keep_open"] != "true" {
		_ = ps.CloseWrite()
	}

	var writeMu sync.Mutex
	ctrlStream := &clientLockedWriteStream{PacketStream: ps, mu: &writeMu}

	for {
		respPkt, err := ps.ReadPacket(ctx)
		if err != nil {
			if err == io.EOF && ctx.Err() == nil {
				if eofH, ok := c.protocol.Codec().(codec.StreamEOFHandler); ok {
					respEnv, decErr := eofH.HandleEOF(ctx, ps, spec, reg)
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
			err = ctxAwareErr(ctx, err)
			c.selector.Report(naming.Feedback{
				Endpoint:  ep,
				Latency:   time.Since(start),
				Err:       err,
				Retryable: errors.IsRetryable(err),
			})
			return nil, err
		}
		if respPkt == nil {
			continue
		}
		if ch := c.protocol.ControlHandler(); ch != nil {
			handled, ctrlErr := ch.HandleControl(ctx, ctrlStream, respPkt)
			if ctrlErr != nil {
				c.selector.Report(naming.Feedback{Endpoint: ep, Latency: time.Since(start), Err: ctrlErr, Retryable: errors.IsRetryable(ctrlErr)})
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

// DoStream executes fn with a Filter-wrapped bidirectional pipeline.Stream across the full stream lifetime.
func (c *Client) DoStream(ctx context.Context, service, method string, meta message.Metadata, fn pipeline.StreamHandler, opts ...CallOption) error {
	if c == nil || c.transport == nil || c.protocol == nil {
		return errors.New(errors.CodeInvalidArgument, "client requires non-nil transport and protocol")
	}
	if fn == nil {
		return errors.New(errors.CodeInvalidArgument, "DoStream requires non-nil handler")
	}
	return c.runStream(ctx, service, method, meta, fn, opts...)
}

// OpenStream opens a Filter-wrapped streaming pipeline.Stream through Logical Call and Per-Attempt FilterChains.
//
// The returned Stream also implements io.Closer. The Filter chain (timeouts,
// metrics, breakers, …) stays active for the whole stream lifetime and the
// underlying PacketStream is released when the caller invokes Close (or
// CloseStream), when ctx is cancelled, or when Recv returns a terminal error
// (including io.EOF for ServerStream, or after CloseSend on Client/Bidi streams).
// Callers should always Close the stream when done.
func (c *Client) OpenStream(ctx context.Context, service, method string, meta message.Metadata, opts ...CallOption) (pipeline.Stream, error) {
	if c == nil || c.transport == nil || c.protocol == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "client requires non-nil transport and protocol")
	}
	ready := make(chan *openedStream, 1)
	finished := make(chan struct{})
	var (
		delivered atomic.Pointer[openedStream]
		runErrMu  sync.Mutex
		runErr    error
	)
	getRunErr := func() error {
		runErrMu.Lock()
		defer runErrMu.Unlock()
		return runErr
	}
	var explicitFullDuplex bool
	if len(opts) > 0 {
		var cc callConfig
		for _, opt := range opts {
			if opt != nil {
				opt(&cc)
			}
		}
		explicitFullDuplex = cc.pattern == message.PatternBidiStream ||
			cc.pattern == message.PatternClientStream ||
			(cc.streamSpec != nil && cc.streamSpec.Operation != nil &&
				(pipeline.MessagePattern(cc.streamSpec.Operation.Pattern) == message.PatternBidiStream ||
					pipeline.MessagePattern(cc.streamSpec.Operation.Pattern) == message.PatternClientStream))
	}
	go func() {
		defer close(finished)
		err := c.runStream(ctx, service, method, meta, func(sctx context.Context, s pipeline.Stream) error {
			if prev := delivered.Load(); prev != nil {
				// A retrying Filter re-entered after the stream was handed out:
				// never re-deliver, surface the original terminal state.
				return detachedErr(prev.terminalErr())
			}
			fullDuplex := explicitFullDuplex
			if ci, ok := pipeline.CallInfoFromContext(sctx); ok && ci.Operation != nil {
				fullDuplex = ci.Pattern == message.PatternBidiStream || ci.Pattern == message.PatternClientStream
			}
			st := &openedStream{Stream: s, fullDuplex: fullDuplex, release: make(chan struct{}), finished: finished, getRunErr: getRunErr}
			delivered.Store(st)
			ready <- st
			select {
			case <-st.release:
			case <-sctx.Done():
				st.terminate(errors.From(sctx.Err()))
			}
			return detachedErr(st.terminalErr())
		}, opts...)
		runErrMu.Lock()
		runErr = err
		runErrMu.Unlock()
	}()
	select {
	case st := <-ready:
		return st, nil
	case <-finished:
		if st := delivered.Load(); st != nil {
			return st, nil
		}
		err := getRunErr()
		if err == nil {
			err = errors.New(errors.CodeInternal, "stream chain completed without opening a stream")
		}
		return nil, err
	}
}

// detachedErr marks a post-delivery terminal error non-retryable so retry
// Filters never redial a stream that was already handed to the caller.
func detachedErr(err error) error {
	if err == nil {
		return nil
	}
	return errors.From(err).WithRetryable(false)
}

// CloseStream closes a Stream returned by OpenStream (or any io.Closer stream).
// It is a no-op for streams that do not implement io.Closer.
func CloseStream(s pipeline.Stream) error {
	if cl, ok := s.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

// openedStream is the caller-facing Stream returned by OpenStream. It keeps the
// Filter chain goroutine parked until the stream terminates.
type openedStream struct {
	pipeline.Stream
	fullDuplex bool
	release    chan struct{}
	finished   <-chan struct{}
	getRunErr  func() error
	once       sync.Once
	mu         sync.Mutex
	err        error
	sendDone   atomic.Bool
}

func (o *openedStream) terminate(err error) {
	o.once.Do(func() {
		o.mu.Lock()
		o.err = err
		o.mu.Unlock()
		close(o.release)
	})
}

func (o *openedStream) terminalErr() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
}

func (o *openedStream) CloseSend() error {
	err := o.Stream.CloseSend()
	o.sendDone.Store(true)
	return err
}

// Recv releases the stream lifecycle on any non-EOF error, on io.EOF for
// non-full-duplex streams (and untyped OpenStream calls), or on io.EOF after
// CloseSend for declared Client/Bidi streams.
func (o *openedStream) Recv() (*message.Envelope, error) {
	select {
	case <-o.release:
		if term := o.terminalErr(); term != nil {
			return nil, term
		}
	default:
	}
	env, err := o.Stream.Recv()
	if err != nil {
		if err == io.EOF {
			if !o.fullDuplex || o.sendDone.Load() {
				o.terminate(nil)
			}
		} else {
			if term := o.terminalErr(); term != nil {
				return nil, term
			}
			o.terminate(err)
		}
	}
	return env, err
}

// Close ends the stream, waits for the Filter chain to unwind and the
// underlying PacketStream to be closed, and returns any terminal runStream error.
func (o *openedStream) Close() error {
	o.terminate(nil)
	<-o.finished
	if o.getRunErr != nil {
		return o.getRunErr()
	}
	return nil
}

func (c *Client) runStream(ctx context.Context, service, method string, meta message.Metadata, fn pipeline.StreamHandler, opts ...CallOption) error {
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
	if spec == nil {
		spec = cc.streamSpec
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
	} else if spec != nil && spec.Operation != nil && spec.Operation.Pattern != "" {
		pattern = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	env := &message.Envelope{
		Service: service,
		Method:  method,
		Pattern: pattern,
		Meta:    mergedMeta,
	}

	idempotent := false
	if spec != nil && spec.Operation != nil {
		idempotent = spec.Operation.Idempotent
	}
	if cc.idempotent != nil {
		idempotent = *cc.idempotent
	}
	ctx = ContextWithIdempotent(ctx, idempotent)

	logicalInfo := buildClientCallInfo(pipeline.StageClientLogical, c.protocol.Name(), env, spec, nil, 0)
	logicalCtx := pipeline.WithCallInfo(ctx, logicalInfo)
	lcs := &lazyClientStream{
		fallbackCtx:  logicalCtx,
		fallbackMeta: mergedMeta.Clone(),
	}

	var attemptCounter atomic.Int32
	logicalEntry := func(lCtx context.Context, s pipeline.Stream) error {
		n := int(attemptCounter.Add(1))
		// Always seed outbound attempt metadata from Logical-stage outbound meta
		// (never from a previous failed attempt's inbound response headers).
		attemptMeta := lcs.outboundMetaCopy()
		if attemptMeta == nil {
			attemptMeta = mergedMeta.Clone()
		}
		if attemptMeta.Get(message.MetaDeadline) != "" {
			if dl, hasDL := lCtx.Deadline(); hasDL {
				rem := time.Until(dl).Milliseconds()
				if rem <= 0 {
					return errors.From(context.DeadlineExceeded)
				}
				attemptMeta = message.EnsureMetadata(attemptMeta)
				attemptMeta.Set(message.MetaDeadline, strconv.FormatInt(rem, 10))
			}
		}
		ep, err := c.selector.Select(lCtx, c.target, attemptMeta)
		if err != nil {
			return err
		}
		start := time.Now()
		attemptEnv := env.Clone()
		attemptEnv.Meta = attemptMeta.Clone()

		epCopy := ep.Clone()
		attemptInfo := buildClientCallInfo(pipeline.StageClientAttempt, c.protocol.Name(), attemptEnv, spec, &epCopy, n)
		attemptCtx := pipeline.WithCallInfo(lCtx, attemptInfo)

		// Per-attempt outbound metadata stream: StageClientAttempt interceptors
		// read/mutate outMeta safely BEFORE dial without blocking on HTTP response
		// headers, and injected headers (traceparent, deadline, auth) hit the wire.
		attemptOut := &clientAttemptOutboundStream{
			Stream:  s,
			lcs:     lcs,
			outCtx:  attemptCtx,
			outMeta: attemptMeta,
		}

		// Dial and handshake execute INSIDE c.attemptChain.WrapStream so circuit
		// breakers / rate limiters reject before opening sockets and observe dial errors.
		wrappedAttempt := c.attemptChain.WrapStream(attemptInfo, func(sCtx context.Context, sw pipeline.Stream) error {
			dialMeta := attemptOut.outMeta.Clone()
			dialEnv := env.Clone()
			dialEnv.Meta = dialMeta.Clone()
			head := transport.StreamHead{
				Path:    dialEnv.FullMethod(),
				Headers: dialMeta,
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
			if shp, ok := c.protocol.Codec().(codec.StreamHeadPreparer); ok {
				if err := shp.PrepareStreamHead(sCtx, dialEnv, spec, c.protocol.CodecRegistry(), &head); err != nil {
					return err
				}
			}
			ps, err := c.openAttemptStreamWithHead(sCtx, ep, head)
			if err != nil {
				return ctxAwareErr(sCtx, err)
			}
			stopWatch := context.AfterFunc(sCtx, func() { _ = ps.Close() })
			defer func() {
				stopWatch()
				_ = ps.Close()
			}()

			var session message.SessionView
			if hs := c.protocol.Handshaker(); hs != nil {
				session, err = hs.ClientHandshake(sCtx, ps)
				if err != nil {
					return ctxAwareErr(sCtx, err)
				}
			}

			attemptState := &clientAttemptStream{
				ctx:     sCtx,
				ps:      ps,
				codec:   c.protocol.Codec(),
				reg:     c.protocol.CodecRegistry(),
				spec:    spec,
				session: session,
				control: c.protocol.ControlHandler(),
			}
			lcs.attach(attemptState)
			defer lcs.detach(attemptState)
			return fn(sCtx, sw)
		})
		runErr := wrappedAttempt(attemptCtx, attemptOut)

		c.selector.Report(naming.Feedback{
			Endpoint:  ep,
			Latency:   time.Since(start),
			Err:       runErr,
			Retryable: errors.IsRetryable(runErr),
		})
		return runErr
	}

	wrappedLogical := c.logicalChain.WrapStream(logicalInfo, logicalEntry)
	return wrappedLogical(logicalCtx, lcs)
}

func buildClientCallInfo(stage pipeline.Stage, protoName string, env *message.Envelope, spec *contract.OperationSpec, ep *naming.Endpoint, attempt int) pipeline.CallInfo {
	info := pipeline.CallInfo{
		Stage:    stage,
		Protocol: protoName,
		Endpoint: ep,
		Attempt:  attempt,
	}
	if ep != nil {
		info.PeerAddr = ep.Address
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
	var framer transport.Framer
	if hfp, ok := c.protocol.(protocol.HeadFramerProvider); ok {
		framer = hfp.NewFramerForHead(head)
	} else {
		framer = c.protocol.NewFramer()
	}
	var (
		ps  transport.PacketStream
		err error
	)
	reg := c.protocol.CodecRegistry()
	if framer == nil {
		ps, err = c.transport.OpenPacketStream(ctx, target, head)
	} else {
		var bs transport.ByteStream
		bs, err = c.transport.OpenByteStream(ctx, target, head)
		if err == nil {
			ps = transport.Frame(bs, framer, reg.EffectiveMaxRecvSize(), reg.EffectiveMaxSendSize())
		}
	}
	if err != nil {
		return nil, err
	}
	ps = c.packetFilters.WrapPacketStream(ps, c.protocol.Name(), ep.Address, "")
	ps = transport.LimitSend(ps, reg.EffectiveMaxSendSize())
	return transport.LimitRecv(ps, reg.EffectiveMaxRecvSize()), nil
}

type clientAttemptStream struct {
	ctxMu   sync.RWMutex
	ctx     context.Context
	writeMu sync.Mutex
	ps      transport.PacketStream
	codec   codec.EnvelopeCodec
	reg     *codec.Registry
	spec    *contract.OperationSpec
	session message.SessionView
	control protocol.ControlHandler
}

func (a *clientAttemptStream) setContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	a.ctxMu.Lock()
	a.ctx = ctx
	a.ctxMu.Unlock()
}

func (a *clientAttemptStream) currentCtx() context.Context {
	a.ctxMu.RLock()
	defer a.ctxMu.RUnlock()
	return a.ctx
}

type clientAttemptOutboundStream struct {
	pipeline.Stream
	lcs     *lazyClientStream
	outCtx  context.Context
	outMeta message.Metadata
}

func (s *clientAttemptOutboundStream) Context() context.Context {
	if s.lcs != nil {
		if st := s.lcs.active.Load(); st != nil {
			return st.currentCtx()
		}
	}
	return s.outCtx
}

func (s *clientAttemptOutboundStream) Meta() message.Metadata {
	return s.outMeta
}

type lazyClientStream struct {
	active       atomic.Pointer[clientAttemptStream]
	fallbackCtx  context.Context
	fallbackMeta message.Metadata
}

func (s *lazyClientStream) attach(st *clientAttemptStream) {
	s.active.Store(st)
}

func (s *lazyClientStream) detach(st *clientAttemptStream) {
	s.active.CompareAndSwap(st, nil)
}

func (s *lazyClientStream) outboundMetaCopy() message.Metadata {
	return s.fallbackMeta.Clone()
}

func (s *lazyClientStream) Context() context.Context {
	if st := s.active.Load(); st != nil {
		return st.currentCtx()
	}
	return s.fallbackCtx
}

func (s *lazyClientStream) Meta() message.Metadata {
	return s.fallbackMeta
}

func (s *lazyClientStream) Session() message.SessionView {
	if st := s.active.Load(); st != nil {
		return st.session
	}
	return nil
}

func (s *lazyClientStream) CloseSend() error {
	st := s.active.Load()
	if st == nil || st.ps == nil {
		return errors.New(errors.CodeFailedPrecondition, "stream is not connected")
	}
	st.writeMu.Lock()
	defer st.writeMu.Unlock()
	return st.ps.CloseWrite()
}

func (s *lazyClientStream) Send(msg *message.Envelope) error {
	st := s.active.Load()
	if st == nil || st.ps == nil {
		return errors.New(errors.CodeFailedPrecondition, "stream is not connected")
	}
	ctx := st.currentCtx()
	if msg == nil {
		msg = &message.Envelope{}
	}
	if msg.Service == "" && st.spec != nil && st.spec.Operation != nil {
		cp := msg.Clone()
		cp.Service = st.spec.Operation.Service
		cp.Method = st.spec.Operation.Name
		if cp.Pattern == 0 {
			cp.Pattern = pipeline.MessagePattern(st.spec.Operation.Pattern)
		}
		msg = cp
	}
	pkt, err := st.codec.EncodeRequest(ctx, msg, st.spec, st.reg)
	if err != nil {
		return err
	}
	if pkt == nil {
		return nil
	}
	st.writeMu.Lock()
	err = st.ps.WritePacket(ctx, pkt)
	st.writeMu.Unlock()
	return ctxAwareErr(ctx, err)
}

func (s *lazyClientStream) Recv() (*message.Envelope, error) {
	st := s.active.Load()
	if st == nil || st.ps == nil {
		return nil, errors.New(errors.CodeFailedPrecondition, "stream is not connected")
	}
	ctx := st.currentCtx()
	ctrlStream := &clientLockedWriteStream{PacketStream: st.ps, mu: &st.writeMu}
	for {
		pkt, err := st.ps.ReadPacket(ctx)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, errors.From(ctxErr)
			}
			if err == io.EOF {
				if eofH, ok := st.codec.(codec.StreamEOFHandler); ok {
					env, eofErr := eofH.HandleEOF(ctx, st.ps, st.spec, st.reg)
					if eofErr != nil {
						return nil, eofErr
					}
					if env != nil {
						env.Session = st.session
						return env, nil
					}
				}
				return nil, io.EOF
			}
			return nil, ctxAwareErr(ctx, err)
		}
		if pkt == nil {
			continue
		}
		if st.control != nil {
			handled, cerr := st.control.HandleControl(ctx, ctrlStream, pkt)
			if cerr != nil {
				return nil, cerr
			}
			if handled {
				continue
			}
		}
		env, err := st.codec.DecodeResponse(ctx, st.ps, pkt, st.spec, st.reg)
		if err != nil {
			return nil, err
		}
		if env != nil {
			env.Session = st.session
		}
		return env, nil
	}
}

// ctxAwareErr normalizes attempt I/O failures into canonical *errors.Error:
// a cancelled/expired ctx wins over the secondary I/O error it caused, a
// bare EOF (peer closed before responding) becomes retryable Unavailable, and
// raw non-Argos I/O errors are wrapped into canonical retryable Unavailable.
func ctxAwareErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.From(ctxErr)
		}
	}
	if stderrors.Is(err, io.EOF) || stderrors.Is(err, io.ErrUnexpectedEOF) {
		return errors.Wrap(errors.CodeUnavailable, "connection closed before response", err).
			WithDomain(errors.DomainFramework).
			WithRetryable(true)
	}
	var ae *errors.Error
	if stderrors.As(err, &ae) && ae != nil {
		return err
	}
	return errors.Wrap(errors.CodeUnavailable, "transport I/O error", err).
		WithDomain(errors.DomainFramework).
		WithRetryable(true)
}
