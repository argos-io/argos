// Package binary implements Argos Stack 1: custom binary RPC over ByteStreams
// (TCP/TLS/UDS/MemPipe) with length-prefixed framing, L2 Ping/Pong control frames,
// pluggable Serializers/Compressors, and single-connection concurrent multiplexing.
package binary

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"maps"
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
	FrameRequest          uint8 = 1
	FrameResponse         uint8 = 2
	FramePing             uint8 = 3
	FramePong             uint8 = 4
	FrameStreamChunk      uint8 = 5
	FrameStreamCloseWrite uint8 = 6
	FrameStreamEnd        uint8 = 7
	FrameStreamOpen       uint8 = 8
	FrameStreamCancel     uint8 = 9
)

const (
	FlagCompressed uint8 = 0x01
	FlagMuxServer  uint8 = 0x02
)

const (
	attrBinStream  = "argos.bin.stream"
	attrBinService = "argos.bin.service"
	attrBinMethod  = "argos.bin.method"
	attrBinPattern = "argos.bin.pattern"
	attrMuxConnID  = "argos.mux.conn_id"
)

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
		reg:   reg,
		codec: EnvelopeCodec{state: &streamConnState{active: make(map[string]uint64)}},
		ctrl:  &ControlHandler{},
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
	return binaryFramer{}
}

func (p *Protocol) Codec() codec.EnvelopeCodec              { return p.codec }
func (p *Protocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return p.ctrl }

var _ transport.ByteStreamFramer = binaryFramer{}

// binaryFramer wraps lengthprefixed.Framer and exposes the ARG1 uint64 streamID
// on Packet.Headers[peer.HeaderCorrelationID] so core/server can demultiplex
// concurrent Unary packets arriving during an active StreamHandler.Recv.
type binaryFramer struct {
	lengthprefixed.Framer
}

func annotateCorrelationHeader(pkt *transport.Packet) *transport.Packet {
	if pkt != nil && len(pkt.Payload) >= headerLength && string(pkt.Payload[:4]) == magicBytes {
		if sid := binary.BigEndian.Uint64(pkt.Payload[7:15]); sid != 0 {
			if pkt.Headers == nil {
				pkt.Headers = make(message.Metadata, 1)
			}
			pkt.Headers.Set(peer.HeaderCorrelationID, strconv.FormatUint(sid, 10))
		}
	}
	return pkt
}

func (f binaryFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	pkt, err := f.Framer.ReadPacket(r, maxBytes)
	if err != nil {
		return nil, err
	}
	return annotateCorrelationHeader(pkt), nil
}

func (f binaryFramer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	pkt, err := f.Framer.ReadByteStreamPacket(bs, maxBytes)
	if err != nil {
		return nil, err
	}
	return annotateCorrelationHeader(pkt), nil
}

// ControlHandler handles L2 Ping/Pong and mux stream control frames without hitting business handlers.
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
		if ps == nil {
			return true, errors.New(errors.CodeInvalidArgument, "binary control packet stream is nil").WithDomain(errors.DomainProtocol)
		}
		if c != nil {
			c.PingsHandled.Add(1)
		}
		pong := encodeRawFrame(FramePong, 0, streamID, nil, nil)
		if err := ps.WritePacket(ctx, &transport.Packet{Payload: pong}); err != nil {
			return true, err
		}
		return true, nil
	case FramePong, FrameStreamOpen, FrameStreamCancel:
		return true, nil
	default:
		return false, nil
	}
}

func ensureRegistry(reg *codec.Registry) *codec.Registry {
	if reg != nil {
		return reg
	}
	r := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	r.DefaultSerializer = js
	r.RegisterSerializer(js)
	return r
}

func isStreamingMsgPattern(p message.Pattern) bool {
	return p == message.PatternServerStream || p == message.PatternClientStream || p == message.PatternBidiStream
}

func isStreamingContractPattern(p contract.Pattern) bool {
	return p == contract.PatternServerStream || p == contract.PatternClientStream || p == contract.PatternBidiStream
}

func contractPatternFromMsg(p message.Pattern) contract.Pattern {
	switch p {
	case message.PatternServerStream:
		return contract.PatternServerStream
	case message.PatternClientStream:
		return contract.PatternClientStream
	case message.PatternBidiStream:
		return contract.PatternBidiStream
	case message.PatternOneWay:
		return contract.PatternOneWay
	default:
		return contract.PatternUnary
	}
}

type streamConnState struct {
	mu     sync.Mutex
	active map[string]uint64
}

func (s *streamConnState) set(key string, sid uint64) {
	if s == nil || key == "" || sid == 0 {
		return
	}
	s.mu.Lock()
	s.active[key] = sid
	s.mu.Unlock()
}

func (s *streamConnState) get(key string) uint64 {
	if s == nil || key == "" {
		return 0
	}
	s.mu.Lock()
	sid := s.active[key]
	s.mu.Unlock()
	return sid
}

func (s *streamConnState) take(key string) uint64 {
	if s == nil || key == "" {
		return 0
	}
	s.mu.Lock()
	sid := s.active[key]
	delete(s.active, key)
	s.mu.Unlock()
	return sid
}

func connStreamKey(ctx context.Context, ps transport.PacketStream) string {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if h, ok := transport.StreamHeadFromContext(ctx); ok {
		head = h
	}
	if cid := head.Attrs[attrMuxConnID]; cid != "" {
		return "mux:" + cid
	}
	return ""
}

// EnvelopeCodec encodes/decodes Binary frames using the configured codec.Registry.
type EnvelopeCodec struct {
	state *streamConnState
}

var (
	_ codec.EnvelopeCodec      = EnvelopeCodec{}
	_ codec.StreamHeadPreparer = EnvelopeCodec{}
	_ codec.StreamHeadResolver = EnvelopeCodec{}
	_ codec.StreamFinalizer    = EnvelopeCodec{}
)

func (EnvelopeCodec) Name() string { return "argos-binary" }

func (EnvelopeCodec) PrepareStreamHead(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, _ *codec.Registry, head *transport.StreamHead) error {
	if head == nil {
		return nil
	}
	head.Scheme = "argos-bin"
	if head.Attrs == nil {
		head.Attrs = make(map[string]string, 4)
	} else {
		head.Attrs = maps.Clone(head.Attrs)
	}
	head.Attrs[attrBinStream] = "true"
	if env != nil {
		head.Attrs[attrBinService] = env.Service
		head.Attrs[attrBinMethod] = env.Method
		head.Attrs[attrBinPattern] = strconv.Itoa(int(env.Pattern))
	} else if spec != nil && spec.Operation != nil {
		head.Attrs[attrBinService] = spec.Operation.Service
		head.Attrs[attrBinMethod] = spec.Operation.Name
	}
	return nil
}

func (EnvelopeCodec) ResolveStreamHead(_ context.Context, ps transport.PacketStream, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if ps == nil {
		return nil, nil, nil
	}
	head := ps.Head()
	if head.Attrs[attrBinStream] != "true" {
		return nil, nil, nil
	}
	svc := head.Attrs[attrBinService]
	meth := head.Attrs[attrBinMethod]
	if svc == "_mcp" {
		return nil, nil, errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over binary protocol").
			WithDomain(errors.DomainProtocol)
	}
	patInt, _ := strconv.Atoi(head.Attrs[attrBinPattern])
	pat := message.Pattern(patInt)
	if !isStreamingMsgPattern(pat) {
		pat = message.PatternBidiStream
	}
	var spec *contract.OperationSpec
	if lookup != nil {
		spec, _ = lookup.LookupOperation(svc, meth)
	}
	if spec == nil {
		spec = &contract.OperationSpec{
			Operation: &contract.Operation{
				Service: svc,
				Name:    meth,
				Pattern: contractPatternFromMsg(pat),
			},
		}
	}
	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    message.EnsureMetadata(head.Headers).Clone(),
	}, spec, nil
}

func (c EnvelopeCodec) DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if pkt == nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "binary request packet is nil").WithDomain(errors.DomainProtocol)
	}
	reg = ensureRegistry(reg)
	ftype, flags, streamID, hdr, payload, err := parseFrame(pkt.Payload, reg.EffectiveMaxRecvSize())
	if err != nil {
		return nil, nil, err
	}
	if ftype == FrameStreamCloseWrite {
		return nil, nil, io.EOF
	}
	if ftype != FrameRequest && ftype != FrameStreamChunk {
		return nil, nil, errors.Newf(errors.CodeInvalidArgument, "expected binary request frame, got type %d", ftype).
			WithDomain(errors.DomainProtocol)
	}

	if hdr.Service == "" || hdr.Method == "" {
		var head transport.StreamHead
		if ps != nil {
			head = ps.Head()
		} else if h, ok := transport.StreamHeadFromContext(ctx); ok {
			head = h
		}
		if hdr.Service == "" {
			hdr.Service = head.Attrs[attrBinService]
		}
		if hdr.Method == "" {
			hdr.Method = head.Attrs[attrBinMethod]
		}
	}
	if hdr.Service == "_mcp" {
		return nil, nil, errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over binary protocol").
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
		if ftype == FrameStreamChunk {
			pat = message.PatternBidiStream
		} else {
			pat = message.PatternUnary
		}
	}
	if streamID != 0 && (ftype == FrameStreamChunk || isStreamingMsgPattern(pat) || (spec != nil && spec.Operation != nil && isStreamingContractPattern(spec.Operation.Pattern))) {
		c.state.set(connStreamKey(ctx, ps), streamID)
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

func (c EnvelopeCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	reg = ensureRegistry(reg)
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
	isStream := (spec != nil && spec.Operation != nil && isStreamingContractPattern(spec.Operation.Pattern)) ||
		(env != nil && isStreamingMsgPattern(env.Pattern))
	if streamID == 0 {
		if reqHead, ok := transport.StreamHeadFromContext(ctx); ok {
			if cid := reqHead.Headers.Get(peer.HeaderCorrelationID); cid != "" {
				streamID, _ = strconv.ParseUint(cid, 10, 64)
			}
		}
	}
	if streamID == 0 && isStream {
		streamID = c.state.get(connStreamKey(ctx, nil))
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
	ftype := FrameResponse
	if respErr == nil && isStream {
		ftype = FrameStreamChunk
	}
	return &transport.Packet{
		Headers: hdr.Meta,
		Payload: encodeRawFrame(ftype, flags, streamID, hdrBytes, payload),
	}, nil
}

func (c EnvelopeCodec) EncodeStreamEnd(ctx context.Context, ps transport.PacketStream, _ bool, streamErr error, spec *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	var streamID uint64
	if ps != nil {
		if cid := ps.Head().Headers.Get(peer.HeaderCorrelationID); cid != "" {
			streamID, _ = strconv.ParseUint(cid, 10, 64)
		}
	}
	if streamID == 0 {
		if reqHead, ok := transport.StreamHeadFromContext(ctx); ok {
			if cid := reqHead.Headers.Get(peer.HeaderCorrelationID); cid != "" {
				streamID, _ = strconv.ParseUint(cid, 10, 64)
			}
		}
	}
	taken := c.state.take(connStreamKey(ctx, ps))
	if streamID == 0 {
		streamID = taken
	}

	var hdr wireHeader
	if spec != nil && spec.Operation != nil {
		hdr.Service = spec.Operation.Service
		hdr.Method = spec.Operation.Name
	}
	if streamErr != nil {
		ae := errors.From(streamErr)
		hdr.ErrCode = ae.Code.String()
		hdr.ErrMsg = ae.Message
		hdr.ErrRetryable = ae.Retryable
		hdr.ErrRemediation = ae.Remediation
		hdr.ErrDetails = ae.Details
	}
	var hdrBytes []byte
	if hdr.Service != "" || hdr.Method != "" || hdr.ErrCode != "" {
		var err error
		hdrBytes, err = json.Marshal(hdr)
		if err != nil {
			return nil, errors.Wrap(errors.CodeInternal, "marshal binary stream-end header", err)
		}
	}
	return &transport.Packet{
		Payload: encodeRawFrame(FrameStreamEnd, 0, streamID, hdrBytes, nil),
	}, nil
}

func (EnvelopeCodec) EncodeRequest(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "binary request envelope is nil").WithDomain(errors.DomainProtocol)
	}
	reg = ensureRegistry(reg)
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
	ftype := FrameRequest
	if isStreamingMsgPattern(env.Pattern) || (spec != nil && spec.Operation != nil && isStreamingContractPattern(spec.Operation.Pattern)) {
		ftype = FrameStreamChunk
	}
	return &transport.Packet{
		Headers: env.Meta.Clone(),
		Attrs:   map[string]string{"http.scheme": "argos-bin"},
		Payload: encodeRawFrame(ftype, flags, 0, hdrBytes, payload),
	}, nil
}

func (EnvelopeCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	if pkt == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "binary response packet is nil").WithDomain(errors.DomainProtocol)
	}
	reg = ensureRegistry(reg)
	ftype, flags, _, hdr, payload, err := parseFrame(pkt.Payload, reg.EffectiveMaxRecvSize())
	if err != nil {
		return nil, err
	}
	if ftype == FrameStreamEnd {
		if hdr.ErrCode != "" && hdr.ErrCode != "ok" {
			code, _ := errors.ParseCode(hdr.ErrCode)
			return nil, errors.New(code, hdr.ErrMsg).
				WithDomain(errors.DomainBusiness).
				WithRetryable(hdr.ErrRetryable).
				WithRemediation(hdr.ErrRemediation).
				WithDetails(hdr.ErrDetails...)
		}
		return nil, io.EOF
	}
	if ftype != FrameResponse && ftype != FrameStreamChunk {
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
	rem := uint64(len(raw) - headerLength)
	if (maxBytes > 0 && uint64(hdrLen) > uint64(maxBytes)) || uint64(hdrLen) > rem {
		return 0, 0, 0, hdr, nil, errors.New(errors.CodeDataLoss, "corrupted binary header length").WithDomain(errors.DomainProtocol)
	}
	hdrEnd := headerLength + int(hdrLen)
	hdrSlice := raw[headerLength:hdrEnd]
	if len(hdrSlice) > 0 {
		if err := json.Unmarshal(hdrSlice, &hdr); err != nil {
			return 0, 0, 0, hdr, nil, errors.Wrap(errors.CodeInvalidArgument, "invalid binary header JSON", err).WithDomain(errors.DomainProtocol)
		}
	}
	payload = raw[hdrEnd:]
	return ftype, flags, streamID, hdr, payload, nil
}

type muxKey struct {
	network string
	address string
}

type muxDial struct {
	done     chan struct{}
	cancel   context.CancelFunc
	waiters  int
	finished bool
	conn     *muxConn
	err      error
}

// MuxOption configures a MuxClientTransport.
type MuxOption func(*MuxClientTransport)

// WithMuxMaxRecvMsgSize sets the maximum inbound frame size accepted by MuxClientTransport.
func WithMuxMaxRecvMsgSize(n int) MuxOption {
	return func(m *MuxClientTransport) {
		if n > 0 {
			m.maxRecv = n
		}
	}
}

// WithMuxMaxSendMsgSize sets the maximum outbound frame size sent by MuxClientTransport.
func WithMuxMaxSendMsgSize(n int) MuxOption {
	return func(m *MuxClientTransport) {
		if n > 0 {
			m.maxSend = n
		}
	}
}

// MuxClientTransport multiplexes unlimited concurrent Unary and Streaming RPCs
// over persistent ByteStreams (TCP/UDS/MemPipe) pooled per (target.Network, target.Address)
// using lengthprefixed framing and streamID routing.
//
// When a pooled connection breaks, every call pending on it fails with a
// retryable UNAVAILABLE error and the connection is discarded; the next call
// transparently redials.
type MuxClientTransport struct {
	underlying transport.ClientTransport
	maxRecv    int
	maxSend    int

	mu         sync.Mutex
	closed     bool
	conns      map[muxKey]*muxConn
	inflight   map[muxKey]*muxDial
	nextID     atomic.Uint64
	nextConnID atomic.Uint64
}

type muxStreamState struct {
	sid           uint64
	isStream      bool
	maxBufBytes   int
	mu            sync.Mutex
	queue         []*transport.Packet
	bufferedBytes int
	done          bool // remote finished (FrameStreamEnd / Unary FrameResponse / conn fail)
	closed        bool // local Close() invoked
	termErr       error
	notify        chan struct{}
}

func newMuxStreamState(sid uint64, isStream bool, maxBufBytes int) *muxStreamState {
	if maxBufBytes <= 0 {
		maxBufBytes = 16 << 20
	}
	return &muxStreamState{
		sid:         sid,
		isStream:    isStream,
		maxBufBytes: maxBufBytes,
		notify:      make(chan struct{}, 1),
	}
}

func (s *muxStreamState) wakeLocked() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *muxStreamState) isDoneOrClosed() bool {
	s.mu.Lock()
	v := s.done || s.closed
	s.mu.Unlock()
	return v
}

// push appends pkt and returns true if this stream reached a terminal state
// (either because terminal==true or its receive buffer overflowed).
func (s *muxStreamState) push(pkt *transport.Packet, terminal bool) bool {
	s.mu.Lock()
	if s.closed || s.done {
		s.mu.Unlock()
		return true
	}
	n := 0
	if pkt != nil {
		n = len(pkt.Payload)
	}
	if s.bufferedBytes+n > s.maxBufBytes {
		s.done = true
		s.termErr = errors.Newf(errors.CodeResourceExhausted,
			"binary mux stream %d receive buffer exceeded %d bytes", s.sid, s.maxBufBytes).
			WithDomain(errors.DomainProtocol)
		s.queue = nil
		s.bufferedBytes = 0
		s.wakeLocked()
		s.mu.Unlock()
		return true
	}
	s.bufferedBytes += n
	s.queue = append(s.queue, pkt)
	if terminal {
		s.done = true
	}
	s.wakeLocked()
	s.mu.Unlock()
	return terminal
}

func (s *muxStreamState) fail(err error) {
	s.mu.Lock()
	if !s.closed && !s.done {
		s.done = true
		s.termErr = err
		s.wakeLocked()
	}
	s.mu.Unlock()
}

// closeLocal marks the stream closed by the caller and reports whether the
// remote side had already completed the stream before Close().
func (s *muxStreamState) closeLocal() (wasRemoteDone bool) {
	s.mu.Lock()
	wasRemoteDone = s.done
	s.closed = true
	s.queue = nil
	s.bufferedBytes = 0
	s.wakeLocked()
	s.mu.Unlock()
	return wasRemoteDone
}

func (s *muxStreamState) pop(ctx context.Context) (*transport.Packet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if len(s.queue) > 0 {
			pkt := s.queue[0]
			s.queue[0] = nil
			s.queue = s.queue[1:]
			if pkt != nil {
				s.bufferedBytes -= len(pkt.Payload)
			}
			if len(s.queue) > 0 || s.done || s.closed {
				s.wakeLocked()
			}
			s.mu.Unlock()
			return pkt, nil
		}
		if s.closed {
			s.mu.Unlock()
			if err := ctx.Err(); err != nil {
				return nil, errors.From(err)
			}
			return nil, errors.New(errors.CodeCanceled, "mux stream closed").WithDomain(errors.DomainProtocol)
		}
		if s.done {
			err := s.termErr
			s.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		s.mu.Unlock()

		select {
		case <-s.notify:
		case <-ctx.Done():
			return nil, errors.From(ctx.Err())
		}
	}
}

// muxConn is the per-connection state of a MuxClientTransport. Stream tables
// and Correlators are scoped to one connection so a broken connection can be
// torn down without poisoning calls made on its replacement.
type muxConn struct {
	key       muxKey
	cancel    context.CancelFunc
	ps        transport.PacketStream
	writeMu   sync.Mutex
	streamsMu sync.Mutex
	failed    bool
	failErr   error
	streams   map[uint64]*muxStreamState
	pingCorr  *protocol.Correlator[uint64]
	peerIsMux atomic.Bool
	done      chan struct{}
	failOnce  sync.Once
}

func (c *muxConn) registerStream(sid uint64, isStream bool, maxBufBytes int) (*muxStreamState, error) {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	if c.failed {
		if c.failErr != nil {
			return nil, c.failErr
		}
		return nil, errors.New(errors.CodeUnavailable, "mux connection closed").WithDomain(errors.DomainProtocol)
	}
	if _, exists := c.streams[sid]; exists {
		return nil, errors.Newf(errors.CodeAlreadyExists, "duplicate mux stream id %d", sid).WithDomain(errors.DomainProtocol)
	}
	st := newMuxStreamState(sid, isStream, maxBufBytes)
	c.streams[sid] = st
	return st, nil
}

func (c *muxConn) removeStream(sid uint64) {
	c.streamsMu.Lock()
	delete(c.streams, sid)
	c.streamsMu.Unlock()
}

func (c *muxConn) findStream(sid uint64) *muxStreamState {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	if sid != 0 {
		return c.streams[sid]
	}
	// Fallback for non-muxed servers (e.g. UDS without peer address) that omit
	// streamID on streaming frames when a single stream is active on c.
	var sole *muxStreamState
	for _, st := range c.streams {
		if st.isStream {
			if sole != nil {
				return nil
			}
			sole = st
		}
	}
	return sole
}

func (c *muxConn) isFailed() bool {
	c.streamsMu.Lock()
	v := c.failed
	c.streamsMu.Unlock()
	return v
}

// fail tears the connection down exactly once, rejecting all pending calls.
func (c *muxConn) fail(err error) {
	c.failOnce.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		_ = c.ps.Close()
		c.streamsMu.Lock()
		c.failed = true
		c.failErr = err
		active := make([]*muxStreamState, 0, len(c.streams))
		for _, st := range c.streams {
			active = append(active, st)
		}
		c.streams = make(map[uint64]*muxStreamState)
		c.streamsMu.Unlock()

		for _, st := range active {
			st.fail(err)
		}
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
func NewMuxClientTransport(underlying transport.ClientTransport, opts ...MuxOption) *MuxClientTransport {
	m := &MuxClientTransport{
		underlying: underlying,
		maxRecv:    transport.DefaultMaxRecvMsgSize,
		maxSend:    transport.DefaultMaxSendMsgSize,
		conns:      make(map[muxKey]*muxConn),
		inflight:   make(map[muxKey]*muxDial),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

func (m *MuxClientTransport) effectiveMaxRecv() int {
	if m != nil && m.maxRecv > 0 {
		return m.maxRecv
	}
	return transport.DefaultMaxRecvMsgSize
}

func (m *MuxClientTransport) effectiveMaxSend() int {
	if m != nil && m.maxSend > 0 {
		return m.maxSend
	}
	return transport.DefaultMaxSendMsgSize
}

func (m *MuxClientTransport) streamBufferLimit() int {
	return max(4*m.effectiveMaxRecv(), 16<<20)
}

func (m *MuxClientTransport) IsSingleSession() bool { return false }

func (m *MuxClientTransport) OpenByteStream(context.Context, transport.Target, transport.StreamHead) (transport.ByteStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "MuxClientTransport exposes multiplexed PacketStreams")
}

func (m *MuxClientTransport) ensureConn(ctx context.Context, target transport.Target) (*muxConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.underlying == nil {
		return nil, errors.New(errors.CodeFailedPrecondition, "mux underlying client transport is nil")
	}
	key := muxKey{network: target.Network, address: target.Address}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New(errors.CodeUnavailable, "mux client transport closed")
	}
	if c := m.conns[key]; c != nil {
		m.mu.Unlock()
		return c, nil
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, errors.From(err)
	}
	if m.conns == nil {
		m.conns = make(map[muxKey]*muxConn)
	}
	if m.inflight == nil {
		m.inflight = make(map[muxKey]*muxDial)
	}
	d := m.inflight[key]
	var (
		startDial  bool
		dialCtx    context.Context
		cancelDial context.CancelFunc
	)
	if d == nil {
		dialCtx, cancelDial = context.WithCancel(context.WithoutCancel(ctx))
		d = &muxDial{
			done:    make(chan struct{}),
			cancel:  cancelDial,
			waiters: 1,
		}
		m.inflight[key] = d
		startDial = true
	} else {
		d.waiters++
	}
	m.mu.Unlock()

	if startDial {
		go m.runDial(key, target, dialCtx, cancelDial, d)
	}

	select {
	case <-d.done:
		if d.err != nil {
			if err := ctx.Err(); err != nil {
				return nil, errors.From(err)
			}
			return nil, d.err
		}
		return d.conn, nil
	case <-ctx.Done():
		m.mu.Lock()
		d.waiters--
		shouldCancel := !d.finished && d.waiters == 0
		m.mu.Unlock()
		if shouldCancel {
			d.cancel()
		}
		return nil, errors.From(ctx.Err())
	}
}

func (m *MuxClientTransport) runDial(key muxKey, target transport.Target, dialCtx context.Context, cancelDial context.CancelFunc, d *muxDial) {
	maxRecv := m.effectiveMaxRecv()
	maxSend := m.effectiveMaxSend()

	connID := strconv.FormatUint(m.nextConnID.Add(1), 10)
	bs, err := m.underlying.OpenByteStream(dialCtx, target, transport.StreamHead{
		Scheme: "argos-bin",
		Attrs:  map[string]string{attrMuxConnID: connID},
	})

	m.mu.Lock()
	d.finished = true
	delete(m.inflight, key)
	if err != nil {
		d.err = err
		close(d.done)
		m.mu.Unlock()
		cancelDial()
		return
	}
	if m.closed || d.waiters == 0 {
		if m.closed {
			d.err = errors.New(errors.CodeUnavailable, "mux client transport closed")
		} else if dialErr := dialCtx.Err(); dialErr != nil {
			d.err = errors.From(dialErr)
		} else {
			d.err = errors.New(errors.CodeCanceled, "mux dial canceled")
		}
		close(d.done)
		m.mu.Unlock()
		cancelDial()
		_ = bs.Close()
		return
	}
	c := &muxConn{
		key:      key,
		cancel:   cancelDial,
		ps:       transport.Frame(bs, lengthprefixed.Framer{}, maxRecv, maxSend),
		streams:  make(map[uint64]*muxStreamState),
		pingCorr: protocol.NewCorrelator[uint64](),
		done:     make(chan struct{}),
	}
	m.conns[key] = c
	d.conn = c
	close(d.done)
	m.mu.Unlock()

	go m.readLoop(c)
}

func (m *MuxClientTransport) evictConn(c *muxConn) {
	if m == nil || c == nil {
		return
	}
	m.mu.Lock()
	if m.conns[c.key] == c {
		delete(m.conns, c.key)
	}
	m.mu.Unlock()
}

// connLost discards c (if it is still current) and fails its pending calls
// with a retryable UNAVAILABLE error (or preserves RESOURCE_EXHAUSTED when an
// inbound frame exceeded MaxRecvMsgSize) so callers may retry on a fresh dial.
func (m *MuxClientTransport) connLost(c *muxConn, cause error) {
	m.evictConn(c)
	if errors.CodeOf(cause) == errors.CodeResourceExhausted {
		c.fail(errors.From(cause))
		return
	}
	err := errors.Wrap(errors.CodeUnavailable, "mux connection lost", cause).
		WithDomain(errors.DomainProtocol).
		WithRetryable(true)
	c.fail(err)
}

func isErrorResponseFrame(raw []byte) bool {
	_, _, _, hdr, _, err := parseFrame(raw, 0)
	return err == nil && hdr.ErrCode != "" && hdr.ErrCode != "ok"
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
		flags := pkt.Payload[6]
		if flags&FlagMuxServer != 0 {
			c.peerIsMux.Store(true)
		}
		sid := binary.BigEndian.Uint64(pkt.Payload[7:15])
		switch ftype {
		case FrameStreamOpen:
			c.peerIsMux.Store(true)
		case FramePong:
			c.pingCorr.Resolve(sid, pkt)
		case FrameResponse:
			if st := c.findStream(sid); st != nil {
				term := !st.isStream || isErrorResponseFrame(pkt.Payload)
				if st.push(pkt, term) {
					c.removeStream(st.sid)
				}
			}
		case FrameStreamChunk:
			if st := c.findStream(sid); st != nil {
				if st.push(pkt, false) {
					c.removeStream(st.sid)
				}
			}
		case FrameStreamEnd:
			if flags&FlagMuxServer == 0 {
				// Non-muxed server closes the connection after completing a stream.
				m.evictConn(c)
			}
			if st := c.findStream(sid); st != nil {
				st.push(pkt, true)
				c.removeStream(st.sid)
			}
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
	isStream := head.Attrs[attrBinStream] == "true"
	sid := m.nextID.Add(1)
	st, err := c.registerStream(sid, isStream, m.streamBufferLimit())
	if err != nil {
		return nil, err
	}

	if isStream {
		patInt, _ := strconv.Atoi(head.Attrs[attrBinPattern])
		hdr := wireHeader{
			Service: head.Attrs[attrBinService],
			Method:  head.Attrs[attrBinMethod],
			Pattern: message.Pattern(patInt),
			Meta:    head.Headers.Clone(),
		}
		hdrBytes, err := json.Marshal(hdr)
		if err != nil {
			c.removeStream(sid)
			return nil, errors.Wrap(errors.CodeInternal, "marshal binary stream-open header", err)
		}
		openFrame := encodeRawFrame(FrameStreamOpen, 0, sid, hdrBytes, nil)
		if m.maxSend > 0 && len(openFrame) > m.maxSend {
			c.removeStream(sid)
			return nil, errors.Newf(errors.CodeResourceExhausted, "binary mux packet size %d exceeds max %d", len(openFrame), m.maxSend).
				WithDomain(errors.DomainProtocol)
		}
		if err := c.write(ctx, openFrame); err != nil {
			c.removeStream(sid)
			if isLocalWriteRejection(err) {
				return nil, err
			}
			m.connLost(c, err)
			return nil, errors.Wrap(errors.CodeUnavailable, "mux stream-open write failed", err).
				WithDomain(errors.DomainProtocol).WithRetryable(true)
		}
	}

	return &muxPacketStream{
		ctx:      ctx,
		mux:      m,
		conn:     c,
		sid:      sid,
		head:     head.Clone(),
		isStream: isStream,
		state:    st,
	}, nil
}

func (m *MuxClientTransport) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	conns := make([]*muxConn, 0, len(m.conns))
	for _, c := range m.conns {
		conns = append(conns, c)
	}
	m.conns = nil
	dials := make([]*muxDial, 0, len(m.inflight))
	for _, d := range m.inflight {
		dials = append(dials, d)
	}
	m.mu.Unlock()

	for _, d := range dials {
		d.cancel()
	}
	for _, d := range dials {
		select {
		case <-d.done:
		case <-ctx.Done():
		}
	}

	closedErr := errors.New(errors.CodeUnavailable, "mux transport closed").WithDomain(errors.DomainProtocol)
	for _, c := range conns {
		c.fail(closedErr)
	}
	for _, c := range conns {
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
	ctx            context.Context
	mux            *MuxClientTransport
	conn           *muxConn
	sid            uint64
	head           transport.StreamHead
	isStream       bool
	state          *muxStreamState
	closeWriteOnce sync.Once
	closeOnce      sync.Once
}

func (s *muxPacketStream) Context() context.Context                              { return s.ctx }
func (s *muxPacketStream) Head() transport.StreamHead                            { return s.head.Clone() }
func (s *muxPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *muxPacketStream) Trailers() message.Metadata                            { return nil }
func (s *muxPacketStream) WriteTrailers(message.Metadata) error                  { return nil }

func (s *muxPacketStream) abortUnary() {
	if !s.isStream {
		s.state.closeLocal()
		s.conn.removeStream(s.sid)
	}
}

func (s *muxPacketStream) CloseWrite() error {
	if !s.isStream {
		return nil
	}
	var first bool
	s.closeWriteOnce.Do(func() { first = true })
	if !first || s.state.isDoneOrClosed() {
		return nil
	}
	wctx := s.ctx
	if wctx == nil || wctx.Err() != nil {
		wctx = context.Background()
	}
	frame := encodeRawFrame(FrameStreamCloseWrite, 0, s.sid, nil, nil)
	if err := s.conn.write(wctx, frame); err != nil {
		if s.state.isDoneOrClosed() {
			return nil
		}
		if isLocalWriteRejection(err) {
			return err
		}
		s.mux.connLost(s.conn, err)
		return errors.Wrap(errors.CodeUnavailable, "mux close-write failed", err).
			WithDomain(errors.DomainProtocol).WithRetryable(true)
	}
	return nil
}

func (s *muxPacketStream) WritePacket(ctx context.Context, pkt *transport.Packet) error {
	if pkt == nil || len(pkt.Payload) < headerLength {
		s.abortUnary()
		return errors.New(errors.CodeInvalidArgument, "invalid binary packet")
	}
	cp := bytes.Clone(pkt.Payload)
	if s.isStream {
		cp[5] = FrameStreamChunk
		svc := s.head.Attrs[attrBinService]
		meth := s.head.Attrs[attrBinMethod]
		if svc != "" || meth != "" {
			hdrLen := int(binary.BigEndian.Uint32(cp[15:19]))
			if headerLength+hdrLen <= len(cp) && !bytes.Contains(cp[headerLength:headerLength+hdrLen], []byte(`"service":`)) {
				if _, flags, _, hdr, payload, err := parseFrame(cp, 0); err == nil {
					if hdr.Service == "" {
						hdr.Service = svc
					}
					if hdr.Method == "" {
						hdr.Method = meth
					}
					if hdr.Pattern == 0 {
						patInt, _ := strconv.Atoi(s.head.Attrs[attrBinPattern])
						hdr.Pattern = message.Pattern(patInt)
					}
					if hdrBytes, merr := json.Marshal(hdr); merr == nil {
						cp = encodeRawFrame(FrameStreamChunk, flags, s.sid, hdrBytes, payload)
					}
				}
			}
		}
	}
	if s.mux != nil && s.mux.maxSend > 0 && len(cp) > s.mux.maxSend {
		s.abortUnary()
		return errors.Newf(errors.CodeResourceExhausted, "binary mux packet size %d exceeds max %d", len(cp), s.mux.maxSend).
			WithDomain(errors.DomainProtocol)
	}
	binary.BigEndian.PutUint64(cp[7:15], s.sid)

	if err := s.conn.write(ctx, cp); err != nil {
		s.abortUnary()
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
	return s.state.pop(ctx)
}

func (s *muxPacketStream) Close() error {
	s.closeOnce.Do(func() {
		wasRemoteDone := s.state.closeLocal()
		s.conn.removeStream(s.sid)
		if s.isStream {
			if s.conn.peerIsMux.Load() {
				if !wasRemoteDone && !s.conn.isFailed() {
					_ = s.conn.write(context.Background(), encodeRawFrame(FrameStreamCancel, 0, s.sid, nil, nil))
				}
			} else {
				// Non-muxed server exits its connection loop after completing one stream.
				s.mux.evictConn(s.conn)
			}
		}
	})
	return nil
}
