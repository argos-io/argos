// Package binary implements Argos Stack 1: custom binary RPC over ByteStreams
// (TCP/TLS/UDS/MemPipe) with length-prefixed framing, L2 Ping/Pong control frames,
// pluggable Serializers/Compressors, and single-connection concurrent multiplexing.
package binary

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	"github.com/argos-io/argos/plugin/framer/lengthprefixed"
)

const (
	magicBytes   = "ARG1"
	wireVersion  = uint8(1)
	headerLength = 19 // 4B magic + 1B ver + 1B type + 1B flags + 8B streamID + 4B hdrLen
)

const (
	FrameRequest  uint8 = 1
	FrameResponse uint8 = 2
	FramePing     uint8 = 3
	FramePong     uint8 = 4
)

const FlagCompressed uint8 = 0x01

type wireHeader struct {
	Service        string           `json:"service,omitempty"`
	Method         string           `json:"method,omitempty"`
	Pattern        message.Pattern  `json:"pattern,omitempty"`
	Meta           message.Metadata `json:"meta,omitempty"`
	Serializer     string           `json:"serializer,omitempty"`
	Compressor     string           `json:"compressor,omitempty"`
	ErrCode        string           `json:"err_code,omitempty"`
	ErrMsg         string           `json:"err_msg,omitempty"`
	ErrRetryable   bool             `json:"err_retryable,omitempty"`
	ErrRemediation string           `json:"err_remediation,omitempty"`
	ErrDetails     []errors.Detail  `json:"err_details,omitempty"`
}

// Option configures the Binary Protocol.
type Option func(*Protocol)

// WithRegistry provides a custom codec.Registry (allowing orthogonal Serializer/Compressor swaps).
func WithRegistry(reg *codec.Registry) Option {
	return func(p *Protocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithMuxClient configures Protocol.NewFramer() to return nil so Client uses MuxClientTransport.
func WithMuxClient(muxed bool) Option {
	return func(p *Protocol) { p.muxed = muxed }
}

// Protocol implements protocol.Protocol for Argos custom binary framing.
type Protocol struct {
	reg   *codec.Registry
	muxed bool
	codec EnvelopeCodec
	ctrl  *ControlHandler
}

// NewProtocol constructs a Binary Protocol defaulting to JSON serializer and identity compressor.
func NewProtocol(opts ...Option) *Protocol {
	reg := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	reg.DefaultSerializer = js
	reg.RegisterSerializer(js)

	p := &Protocol{
		reg:  reg,
		ctrl: &ControlHandler{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

func (p *Protocol) Name() string { return "argos-binary" }

func (p *Protocol) Match(head transport.StreamHead) bool {
	if head.Scheme == "argos-bin" {
		return true
	}
	if len(head.PeekedBytes) >= 4 && string(head.PeekedBytes[:4]) == magicBytes {
		return true
	}
	return len(head.PeekedBytes) >= 8 && string(head.PeekedBytes[4:8]) == magicBytes
}

func (p *Protocol) NewFramer() transport.Framer {
	if p.muxed {
		return nil
	}
	return lengthprefixed.Framer{}
}

func (p *Protocol) Codec() codec.EnvelopeCodec              { return p.codec }
func (p *Protocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return p.ctrl }

// ControlHandler handles L2 Ping/Pong control frames without hitting business handlers.
type ControlHandler struct {
	PingsHandled atomic.Int64
}

func (c *ControlHandler) HandleControl(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet) (bool, error) {
	if pkt == nil || len(pkt.Payload) < headerLength || string(pkt.Payload[:4]) != magicBytes {
		return false, nil
	}
	ftype := pkt.Payload[5]
	streamID := binary.BigEndian.Uint64(pkt.Payload[7:15])
	switch ftype {
	case FramePing:
		c.PingsHandled.Add(1)
		pong := encodeRawFrame(FramePong, 0, streamID, nil, nil)
		if err := ps.WritePacket(ctx, &transport.Packet{Payload: pong}); err != nil {
			return true, err
		}
		return true, nil
	case FramePong:
		return true, nil
	default:
		return false, nil
	}
}

// EnvelopeCodec encodes/decodes Binary frames using the configured codec.Registry.
type EnvelopeCodec struct{}

func (EnvelopeCodec) Name() string { return "argos-binary" }

func (EnvelopeCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	ftype, flags, streamID, hdr, payload, err := parseFrame(pkt.Payload, reg.EffectiveMaxRecvSize())
	if err != nil {
		return nil, nil, err
	}
	if ftype != FrameRequest {
		return nil, nil, errors.Newf(errors.CodeInvalidArgument, "expected binary request frame, got type %d", ftype).
			WithDomain(errors.DomainProtocol)
	}

	if flags&FlagCompressed != 0 {
		comp, ok := reg.ResolveCompressor(hdr.Compressor)
		if !ok {
			return nil, nil, errors.Newf(errors.CodeUnimplemented, "unsupported compressor %q", hdr.Compressor).
				WithDomain(errors.DomainProtocol)
		}
		payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
		if err != nil {
			return nil, nil, err
		}
	}

	var spec *contract.OperationSpec
	if lookup != nil {
		spec, _ = lookup.LookupOperation(hdr.Service, hdr.Method)
	}

	ser, ok := reg.ResolveSerializer(hdr.Serializer)
	if !ok {
		return nil, spec, errors.Newf(errors.CodeUnimplemented, "unsupported serializer %q", hdr.Serializer).
			WithDomain(errors.DomainProtocol)
	}

	var body any
	if spec != nil && spec.NewRequest != nil {
		target := spec.NewRequest()
		if len(payload) > 0 {
			if err := ser.Unmarshal(payload, target); err != nil {
				return nil, spec, err
			}
		}
		body = target
	} else if len(payload) > 0 {
		if ser.Name() == "raw" {
			body = payload
		} else {
			var m map[string]any
			if err := ser.Unmarshal(payload, &m); err == nil {
				body = m
			} else {
				body = payload
			}
		}
	}

	meta := message.EnsureMetadata(hdr.Meta).Clone()
	for k, vals := range pkt.Headers {
		if _, exists := meta[k]; !exists {
			meta[k] = append([]string(nil), vals...)
		}
	}
	if streamID != 0 {
		meta.Set(peer.HeaderCorrelationID, strconv.FormatUint(streamID, 10))
	}
	pat := hdr.Pattern
	if pat == 0 {
		pat = message.PatternUnary
	}
	return &message.Envelope{
		Service: hdr.Service,
		Method:  hdr.Method,
		Pattern: pat,
		Meta:    meta,
		Body:    body,
		Raw:     payload,
	}, spec, nil
}

func (EnvelopeCodec) EncodeResponse(_ context.Context, env *message.Envelope, respErr error, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	ser := reg.DefaultSerializer
	if ser == nil {
		ser = jsoncodec.Serializer{}
	}
	comp := reg.DefaultCompressor
	if comp == nil {
		comp = codec.IdentityCompressor{}
	}

	hdr := wireHeader{
		Serializer: ser.Name(),
		Compressor: comp.Name(),
	}
	var streamID uint64
	var payload []byte
	if env != nil {
		hdr.Service = env.Service
		hdr.Method = env.Method
		hdr.Pattern = env.Pattern
		hdr.Meta = env.Meta.Clone()
		if cid := env.Meta.Get(peer.HeaderCorrelationID); cid != "" {
			streamID, _ = strconv.ParseUint(cid, 10, 64)
		}
		if env.Body != nil {
			var err error
			payload, err = ser.Marshal(env.Body)
			if err != nil {
				return nil, err
			}
		}
	}
	if respErr != nil {
		ae := errors.From(respErr)
		hdr.ErrCode = ae.Code.String()
		hdr.ErrMsg = ae.Message
		hdr.ErrRetryable = ae.Retryable
		hdr.ErrRemediation = ae.Remediation
		hdr.ErrDetails = ae.Details
	}

	var flags uint8
	if comp.Name() != "" && comp.Name() != "identity" && len(payload) > 0 {
		var err error
		payload, err = comp.Compress(payload)
		if err != nil {
			return nil, err
		}
		flags |= FlagCompressed
	}

	hdrBytes, err := json.Marshal(hdr)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "marshal binary response header", err)
	}
	return &transport.Packet{
		Headers: hdr.Meta,
		Payload: encodeRawFrame(FrameResponse, flags, streamID, hdrBytes, payload),
	}, nil
}

func (EnvelopeCodec) EncodeRequest(_ context.Context, env *message.Envelope, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	ser := reg.DefaultSerializer
	if ser == nil {
		ser = jsoncodec.Serializer{}
	}
	comp := reg.DefaultCompressor
	if comp == nil {
		comp = codec.IdentityCompressor{}
	}

	var payload []byte
	if env.Body != nil {
		var err error
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	}
	var flags uint8
	if comp.Name() != "" && comp.Name() != "identity" && len(payload) > 0 {
		var err error
		payload, err = comp.Compress(payload)
		if err != nil {
			return nil, err
		}
		flags |= FlagCompressed
	}

	hdr := wireHeader{
		Service:    env.Service,
		Method:     env.Method,
		Pattern:    env.Pattern,
		Meta:       env.Meta.Clone(),
		Serializer: ser.Name(),
		Compressor: comp.Name(),
	}
	hdrBytes, err := json.Marshal(hdr)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "marshal binary request header", err)
	}
	return &transport.Packet{
		Headers: env.Meta.Clone(),
		Attrs:   map[string]string{"http.scheme": "argos-bin"},
		Payload: encodeRawFrame(FrameRequest, flags, 0, hdrBytes, payload),
	}, nil
}

func (EnvelopeCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	ftype, flags, _, hdr, payload, err := parseFrame(pkt.Payload, reg.EffectiveMaxRecvSize())
	if err != nil {
		return nil, err
	}
	if ftype != FrameResponse {
		return nil, errors.Newf(errors.CodeInvalidArgument, "expected binary response frame, got %d", ftype).
			WithDomain(errors.DomainProtocol)
	}
	if hdr.ErrCode != "" && hdr.ErrCode != "ok" {
		code, _ := errors.ParseCode(hdr.ErrCode)
		return nil, errors.New(code, hdr.ErrMsg).
			WithDomain(errors.DomainBusiness).
			WithRetryable(hdr.ErrRetryable).
			WithRemediation(hdr.ErrRemediation).
			WithDetails(hdr.ErrDetails...)
	}

	if flags&FlagCompressed != 0 {
		comp, ok := reg.ResolveCompressor(hdr.Compressor)
		if !ok {
			return nil, errors.Newf(errors.CodeUnimplemented, "unsupported compressor %q", hdr.Compressor).
				WithDomain(errors.DomainProtocol)
		}
		payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
		if err != nil {
			return nil, err
		}
	}

	ser, ok := reg.ResolveSerializer(hdr.Serializer)
	if !ok {
		return nil, errors.Newf(errors.CodeUnimplemented, "unsupported serializer %q", hdr.Serializer).
			WithDomain(errors.DomainProtocol)
	}

	var body any
	if spec != nil && spec.NewResponse != nil {
		target := spec.NewResponse()
		if len(payload) > 0 {
			if err := ser.Unmarshal(payload, target); err != nil {
				return nil, err
			}
		}
		body = target
	} else if len(payload) > 0 {
		if ser.Name() == "raw" {
			body = payload
		} else {
			var m map[string]any
			if err := ser.Unmarshal(payload, &m); err == nil {
				body = m
			} else {
				body = payload
			}
		}
	}
	return &message.Envelope{
		Service: hdr.Service,
		Method:  hdr.Method,
		Pattern: hdr.Pattern,
		Meta:    message.EnsureMetadata(hdr.Meta).Clone(),
		Body:    body,
		Raw:     payload,
	}, nil
}

func encodeRawFrame(frameType, flags uint8, streamID uint64, hdrBytes, payload []byte) []byte {
	total := headerLength + len(hdrBytes) + len(payload)
	out := make([]byte, total)
	copy(out[0:4], magicBytes)
	out[4] = wireVersion
	out[5] = frameType
	out[6] = flags
	binary.BigEndian.PutUint64(out[7:15], streamID)
	binary.BigEndian.PutUint32(out[15:19], uint32(len(hdrBytes)))
	copy(out[19:19+len(hdrBytes)], hdrBytes)
	copy(out[19+len(hdrBytes):], payload)
	return out
}

func parseFrame(raw []byte, maxBytes int) (ftype, flags uint8, streamID uint64, hdr wireHeader, payload []byte, err error) {
	if len(raw) < headerLength {
		return 0, 0, 0, hdr, nil, errors.New(errors.CodeDataLoss, "binary frame shorter than header").WithDomain(errors.DomainProtocol)
	}
	if string(raw[:4]) != magicBytes || raw[4] != wireVersion {
		return 0, 0, 0, hdr, nil, errors.New(errors.CodeInvalidArgument, "invalid binary magic or version").WithDomain(errors.DomainProtocol)
	}
	ftype = raw[5]
	flags = raw[6]
	streamID = binary.BigEndian.Uint64(raw[7:15])
	hdrLen := binary.BigEndian.Uint32(raw[15:19])
	if maxBytes > 0 && int(hdrLen) > maxBytes || int(hdrLen) > len(raw)-headerLength {
		return 0, 0, 0, hdr, nil, errors.New(errors.CodeDataLoss, "corrupted binary header length").WithDomain(errors.DomainProtocol)
	}
	hdrSlice := raw[headerLength : headerLength+int(hdrLen)]
	if len(hdrSlice) > 0 {
		if err := json.Unmarshal(hdrSlice, &hdr); err != nil {
			return 0, 0, 0, hdr, nil, errors.Wrap(errors.CodeInvalidArgument, "invalid binary header JSON", err).WithDomain(errors.DomainProtocol)
		}
	}
	payload = raw[headerLength+int(hdrLen):]
	return ftype, flags, streamID, hdr, payload, nil
}

// MuxClientTransport multiplexes unlimited concurrent RPCs over a single persistent
// ByteStream (TCP/UDS/MemPipe) using lengthprefixed framing and ID Correlator.
//
// When the shared connection breaks, every call pending on it fails with a
// retryable UNAVAILABLE error and the connection is discarded; the next call
// transparently redials.
type MuxClientTransport struct {
	underlying transport.ClientTransport
	maxRecv    int
	maxSend    int

	mu     sync.Mutex
	closed bool
	conn   *muxConn
	nextID atomic.Uint64
}

// muxConn is the per-connection state of a MuxClientTransport. Correlators
// are scoped to one connection so a broken connection can be torn down
// without poisoning calls made on its replacement.
type muxConn struct {
	ps       transport.PacketStream
	writeMu  sync.Mutex
	respCorr *protocol.Correlator[uint64]
	pingCorr *protocol.Correlator[uint64]
	done     chan struct{}
	failOnce sync.Once
}

// fail tears the connection down exactly once, rejecting all pending calls.
func (c *muxConn) fail(err error) {
	c.failOnce.Do(func() {
		_ = c.ps.Close()
		c.respCorr.Close(err)
		c.pingCorr.Close(err)
	})
}

func (c *muxConn) write(ctx context.Context, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.ps.WritePacket(ctx, &transport.Packet{Payload: payload})
}

// isLocalWriteRejection reports write failures raised before any byte reached
// the wire (context already done, MaxSendMsgSize exceeded, invalid packet);
// the shared connection is still intact after these.
func isLocalWriteRejection(err error) bool {
	switch errors.CodeOf(err) {
	case errors.CodeCanceled, errors.CodeDeadlineExceeded, errors.CodeResourceExhausted, errors.CodeInvalidArgument:
		return true
	}
	return false
}

// NewMuxClientTransport creates a multiplexed PacketStream transport over underlying ByteStream ClientTransport.
func NewMuxClientTransport(underlying transport.ClientTransport) *MuxClientTransport {
	return &MuxClientTransport{
		underlying: underlying,
		maxRecv:    transport.DefaultMaxRecvMsgSize,
		maxSend:    transport.DefaultMaxSendMsgSize,
	}
}

func (m *MuxClientTransport) IsSingleSession() bool { return false }

func (m *MuxClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "MuxClientTransport exposes multiplexed PacketStreams")
}

func (m *MuxClientTransport) ensureConn(ctx context.Context, target transport.Target) (*muxConn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New(errors.CodeUnavailable, "mux client transport closed")
	}
	if m.conn != nil {
		return m.conn, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}
	// Dial with background context so connection survives individual request ctx cancellation.
	bs, err := m.underlying.OpenByteStream(context.Background(), target, transport.StreamHead{Scheme: "argos-bin"})
	if err != nil {
		return nil, err
	}
	c := &muxConn{
		ps:       transport.Frame(bs, lengthprefixed.Framer{}, m.maxRecv, m.maxSend),
		respCorr: protocol.NewCorrelator[uint64](),
		pingCorr: protocol.NewCorrelator[uint64](),
		done:     make(chan struct{}),
	}
	m.conn = c
	go m.readLoop(c)
	return c, nil
}

// connLost discards c (if it is still current) and fails its pending calls
// with a retryable UNAVAILABLE error so callers may retry on a fresh dial.
func (m *MuxClientTransport) connLost(c *muxConn, cause error) {
	m.mu.Lock()
	if m.conn == c {
		m.conn = nil
	}
	m.mu.Unlock()
	err := errors.Wrap(errors.CodeUnavailable, "mux connection lost", cause).
		WithDomain(errors.DomainProtocol).
		WithRetryable(true)
	c.fail(err)
}

func (m *MuxClientTransport) readLoop(c *muxConn) {
	defer close(c.done)
	for {
		pkt, err := c.ps.ReadPacket(context.Background())
		if err != nil {
			m.connLost(c, err)
			return
		}
		if len(pkt.Payload) < headerLength || string(pkt.Payload[:4]) != magicBytes {
			continue
		}
		ftype := pkt.Payload[5]
		sid := binary.BigEndian.Uint64(pkt.Payload[7:15])
		switch ftype {
		case FramePong:
			c.pingCorr.Resolve(sid, pkt)
		case FrameResponse:
			c.respCorr.Resolve(sid, pkt)
		}
	}
}

// SendPing sends an L2 FramePing over the multiplexed connection and awaits FramePong.
func (m *MuxClientTransport) SendPing(ctx context.Context, target transport.Target) error {
	c, err := m.ensureConn(ctx, target)
	if err != nil {
		return err
	}
	sid := m.nextID.Add(1)
	pending, err := c.pingCorr.Register(sid)
	if err != nil {
		return err
	}
	if err := c.write(ctx, encodeRawFrame(FramePing, 0, sid, nil, nil)); err != nil {
		pending.Cancel()
		if isLocalWriteRejection(err) {
			return err
		}
		m.connLost(c, err)
		return errors.Wrap(errors.CodeUnavailable, "mux ping write failed", err).
			WithDomain(errors.DomainProtocol).WithRetryable(true)
	}
	_, err = pending.Wait(ctx)
	return err
}

func (m *MuxClientTransport) OpenPacketStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.PacketStream, error) {
	c, err := m.ensureConn(ctx, target)
	if err != nil {
		return nil, err
	}
	sid := m.nextID.Add(1)
	pending, err := c.respCorr.Register(sid)
	if err != nil {
		return nil, err
	}
	return &muxPacketStream{
		ctx:     ctx,
		mux:     m,
		conn:    c,
		sid:     sid,
		head:    head,
		pending: pending,
	}, nil
}

func (m *MuxClientTransport) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	c := m.conn
	m.conn = nil
	m.mu.Unlock()

	if c != nil {
		c.fail(errors.New(errors.CodeUnavailable, "mux transport closed").WithDomain(errors.DomainProtocol))
		select {
		case <-c.done:
		case <-ctx.Done():
		}
	}
	if m.underlying != nil {
		return m.underlying.Close(ctx)
	}
	return nil
}

type muxPacketStream struct {
	ctx     context.Context
	mux     *MuxClientTransport
	conn    *muxConn
	sid     uint64
	head    transport.StreamHead
	pending *protocol.Pending[uint64]
	once    sync.Once
}

func (s *muxPacketStream) Context() context.Context                              { return s.ctx }
func (s *muxPacketStream) Head() transport.StreamHead                            { return s.head }
func (s *muxPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *muxPacketStream) Trailers() message.Metadata                            { return nil }
func (s *muxPacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *muxPacketStream) CloseWrite() error                                     { return nil }

func (s *muxPacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	if pkt == nil || len(pkt.Payload) < headerLength {
		return errors.New(errors.CodeInvalidArgument, "invalid binary packet")
	}
	cp := bytes.Clone(pkt.Payload)
	binary.BigEndian.PutUint64(cp[7:15], s.sid)

	if err := s.conn.write(ctx, cp); err != nil {
		s.pending.Cancel()
		if isLocalWriteRejection(err) {
			return err
		}
		s.mux.connLost(s.conn, err)
		return errors.Wrap(errors.CodeUnavailable, "mux write failed", err).
			WithDomain(errors.DomainProtocol).WithRetryable(true)
	}
	return nil
}

func (s *muxPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	return s.pending.Wait(ctx)
}

func (s *muxPacketStream) Close() error {
	s.once.Do(func() {
		s.pending.Cancel()
	})
	return nil
}
