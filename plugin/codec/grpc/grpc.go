package grpccodec

import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

const (
	attrHTTPMethod       = "http.method"
	attrHTTPPath         = "http.path"
	attrHTTPStatus       = "http.status"
	attrHTTPH2C          = "http.h2c"
	attrHTTPTrailersOnly = "http.trailers_only"
	attrHTTPSkipEmpty    = "http.skip_empty_write"
)

// Option configures a gRPC / gRPC-Web Protocol instance.
type Option func(*Protocol)

// WithRegistry sets a custom codec.Registry (defaulting to json + gzip, or proto when provided).
func WithRegistry(reg *codec.Registry) Option {
	return func(p *Protocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithWebMode switches client framing/headers and protocol matching to application/grpc-web.
// When false (default), a server Protocol accepts both native gRPC (HTTP/2) and gRPC-Web.
func WithWebMode(web bool) Option {
	return func(p *Protocol) {
		p.webMode = web
		if web && !p.forceH2CSet {
			p.forceH2C = false
		}
	}
}

// WithCodecName selects the preferred outbound codec subtype ("proto" or "json").
func WithCodecName(name string) Option {
	return func(p *Protocol) {
		p.codecName = strings.ToLower(strings.TrimSpace(name))
	}
}

// WithCompressor enables outbound message compression using the named compressor in Registry (e.g. "gzip").
func WithCompressor(name string) Option {
	return func(p *Protocol) {
		p.compressorName = strings.ToLower(strings.TrimSpace(name))
	}
}

// WithForceH2C configures whether outbound native gRPC client streams request cleartext h2c.
func WithForceH2C(force bool) Option {
	return func(p *Protocol) {
		p.forceH2C = force
		p.forceH2CSet = true
	}
}

// Protocol implements protocol.Protocol for native gRPC (HTTP/2) and gRPC-Web.
type Protocol struct {
	reg            *codec.Registry
	webMode        bool
	codecName      string
	compressorName string
	forceH2C       bool
	forceH2CSet    bool
	codec          EnvelopeCodec
}

// NewProtocol constructs a native gRPC / gRPC-Web Protocol with zero third-party RPC dependencies.
func NewProtocol(opts ...Option) *Protocol {
	reg := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	reg.DefaultSerializer = js
	reg.RegisterSerializer(js)
	reg.RegisterCompressor(gzipcodec.Compressor{})

	p := &Protocol{
		reg:      reg,
		forceH2C: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.codec = EnvelopeCodec{p: p}
	return p
}

func (p *Protocol) Name() string {
	if p.webMode {
		return "grpc-web"
	}
	return "grpc"
}

func (p *Protocol) Match(head transport.StreamHead) bool {
	ct := mediaType(head.Headers.Get("content-type"))
	if p.webMode {
		return ct == "application/grpc-web" || strings.HasPrefix(ct, "application/grpc-web+")
	}
	return ct == "application/grpc" ||
		strings.HasPrefix(ct, "application/grpc+") ||
		ct == "application/grpc-web" ||
		strings.HasPrefix(ct, "application/grpc-web+")
}

// NewFramer returns a per-stream envelope5 framer that stamps each inbound
// data message with its 1-based ordinal (attrMsgSeq) so the codec can reject
// a second request message on non-client-streaming RPCs.
func (p *Protocol) NewFramer() transport.Framer { return &seqFramer{} }

// attrMsgSeq carries the 1-based ordinal of a data message within its stream.
const attrMsgSeq = "grpc.msg_seq"

// seqFramer wraps envelope5.Framer, counting data (non-trailer) frames. Reads
// are serialized by transport.Frame, so the counter needs no locking.
type seqFramer struct {
	envelope5.Framer
	n int
}

func (f *seqFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	pkt, err := f.Framer.ReadPacket(r, maxBytes)
	if err != nil || pkt == nil || pkt.Flags&envelope5.FlagGRPCWebTrailer != 0 {
		return pkt, err
	}
	f.n++
	if pkt.Attrs == nil {
		pkt.Attrs = make(map[string]string, 1)
	}
	pkt.Attrs[attrMsgSeq] = strconv.Itoa(f.n)
	return pkt, nil
}

func (p *Protocol) Codec() codec.EnvelopeCodec { return p.codec }
func (p *Protocol) CodecRegistry() *codec.Registry {
	return p.reg
}
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

func (p *Protocol) outboundCodecName(reg *codec.Registry) string {
	if p.codecName != "" {
		return p.codecName
	}
	if reg != nil {
		if _, ok := reg.ResolveSerializer("application/proto"); ok {
			return "proto"
		}
		if reg.DefaultSerializer != nil {
			return reg.DefaultSerializer.Name()
		}
	}
	return "json"
}

func (p *Protocol) outboundContentType(reg *codec.Registry) string {
	sub := p.outboundCodecName(reg)
	prefix := "application/grpc"
	if p.webMode {
		prefix = "application/grpc-web"
	}
	if sub == "" {
		return prefix
	}
	return prefix + "+" + sub
}

// EnvelopeCodec implements native gRPC and gRPC-Web request/response/stream translation.
type EnvelopeCodec struct {
	p *Protocol
}

var (
	_ codec.EnvelopeCodec      = EnvelopeCodec{}
	_ codec.StreamHeadResolver = EnvelopeCodec{}
	_ codec.StreamFinalizer    = EnvelopeCodec{}
	_ codec.StreamEOFHandler   = EnvelopeCodec{}
	_ codec.StreamHeadPreparer = EnvelopeCodec{}
)

func (EnvelopeCodec) Name() string { return "grpc" }

func (c EnvelopeCodec) ResolveStreamHead(_ context.Context, ps transport.PacketStream, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if ps == nil {
		return nil, nil, nil
	}
	head := ps.Head()
	svc, meth := splitFullMethod(head.Path)
	meta := sanitizeInboundMeta(head.Headers)

	if err := validateInboundBinaryHeaders(meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil, err
	}
	if err := applyInboundTimeout(head.Headers, meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil, err
	}

	var spec *contract.OperationSpec
	pat := message.PatternUnary
	if lookup != nil {
		if svc == "" || meth == "" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "invalid gRPC method path %q", head.Path).
					WithDomain(errors.DomainProtocol)
		}
		var ok bool
		spec, ok = lookup.LookupOperation(svc, meth)
		if !ok {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "unknown gRPC method %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		if spec != nil && spec.Operation != nil {
			pat = pipeline.MessagePattern(spec.Operation.Pattern)
		}
	}

	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    meta,
	}, spec, nil
}

func (c EnvelopeCodec) DecodeRequest(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{
			Method:  pkt.Attrs[attrHTTPMethod],
			Path:    pkt.Attrs[attrHTTPPath],
			Headers: pkt.Headers.Clone(),
		}
	}

	svc, meth := splitFullMethod(head.Path)
	meta := sanitizeInboundMeta(head.Headers)
	if pkt != nil && len(pkt.Headers) > 0 && len(meta) == 0 {
		meta = sanitizeInboundMeta(pkt.Headers)
	}

	var spec *contract.OperationSpec
	if lookup != nil {
		var ok bool
		if svc != "" && meth != "" {
			spec, ok = lookup.LookupOperation(svc, meth)
		}
		if !ok {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "unknown gRPC method %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
	}

	if err := validateInboundBinaryHeaders(meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
	}
	if err := applyInboundTimeout(head.Headers, meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
	}
	if pkt != nil && pkt.Attrs[attrMsgSeq] != "" && pkt.Attrs[attrMsgSeq] != "1" && !acceptsMultipleRequests(spec) {
		// Unary and server-streaming RPCs carry exactly one request message;
		// a second data frame must not be dispatched as a new call (grpc-go
		// reports this cardinality violation as INTERNAL).
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.New(errors.CodeInternal,
				"cardinality violation: received more than one request message for a non-client-streaming gRPC method").
				WithDomain(errors.DomainProtocol)
	}

	var payload []byte
	var flags uint8
	if pkt != nil {
		payload = pkt.Payload
		flags = pkt.Flags
	}
	if flags&envelope5.FlagCompressed != 0 {
		enc := head.Headers.Get("grpc-encoding")
		if enc == "" && pkt != nil {
			enc = pkt.Headers.Get("grpc-encoding")
		}
		if enc == "" || strings.EqualFold(enc, "identity") {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.New(errors.CodeInvalidArgument, "gRPC compressed frame missing grpc-encoding header").
					WithDomain(errors.DomainProtocol)
		}
		comp, ok := reg.ResolveCompressor(enc)
		if !ok {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "unsupported grpc-encoding %q", enc).
					WithDomain(errors.DomainProtocol)
		}
		if len(payload) > 0 {
			var err error
			payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
			if err != nil {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
			}
		}
	}

	ct := head.Headers.Get("content-type")
	if ct == "" && pkt != nil {
		ct = pkt.Headers.Get("content-type")
	}
	ser, err := resolveGRPCSerializer(ct, reg)
	if err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
	}

	var body any
	if spec != nil && spec.NewRequest != nil {
		target := spec.NewRequest()
		if err := ser.Unmarshal(payload, target); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}
		body = target
	} else if len(payload) > 0 {
		m := make(map[string]any)
		if err := ser.Unmarshal(payload, &m); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}
		body = m
	}

	pat := message.PatternUnary
	if spec != nil && spec.Operation != nil {
		svc = spec.Operation.Service
		meth = spec.Operation.Name
		pat = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    meta,
		Body:    body,
		Raw:     slices.Clone(payload),
	}, spec, nil
}

func (c EnvelopeCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	reqHead, hasReqHead := transport.StreamHeadFromContext(ctx)
	isWeb := c.p != nil && c.p.webMode
	var reqCT, reqAcceptEnc string
	if hasReqHead {
		reqCT = reqHead.Headers.Get("content-type")
		reqAcceptEnc = reqHead.Headers.Get("grpc-accept-encoding")
		if isGRPCWebContentType(reqCT) {
			isWeb = true
		}
	} else if env != nil {
		reqCT = env.Meta.Get("content-type")
		reqAcceptEnc = env.Meta.Get("grpc-accept-encoding")
		if isGRPCWebContentType(reqCT) {
			isWeb = true
		}
	}

	ser, respCT, serErr := c.responseSerializerAndCT(reqCT, isWeb, reg)
	if serErr != nil {
		respCT = "application/grpc"
		if isWeb {
			respCT = "application/grpc-web"
		}
		if respErr == nil {
			respErr = serErr
		}
	}

	headers := make(message.Metadata)
	headers.Set("content-type", respCT)
	if env != nil {
		// On error paths core passes the REQUEST envelope; drop credentials
		// and request-only headers so they are never reflected to the client.
		copyResponseHeaders(env.Meta, headers, reqHead.Headers)
	}

	if respErr != nil {
		trailers := encodeErrorTrailers(respErr)
		if isWeb {
			return &transport.Packet{
				Headers: headers,
				Attrs: map[string]string{
					attrHTTPStatus: "200",
				},
				Flags:   envelope5.FlagGRPCWebTrailer,
				Payload: encodeGRPCWebTrailers(trailers),
			}, nil
		}
		for k, vals := range trailers {
			headers[k] = append([]string(nil), vals...)
		}
		return &transport.Packet{
			Headers: headers,
			Attrs: map[string]string{
				attrHTTPStatus:       "200",
				attrHTTPTrailersOnly: "true",
			},
		}, nil
	}

	var payload []byte
	if env != nil && env.Body != nil && ser != nil {
		var err error
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	} else if env != nil && len(env.Raw) > 0 {
		payload = slices.Clone(env.Raw)
	}

	var flags uint8
	if compName := c.selectResponseCompressor(env, reqAcceptEnc); compName != "" && len(payload) > 0 && reg != nil {
		if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
			compressed, err := comp.Compress(payload)
			if err != nil {
				return nil, err
			}
			payload = compressed
			flags |= envelope5.FlagCompressed
			headers.Set("grpc-encoding", comp.Name())
		}
	}

	pkt := &transport.Packet{
		Headers: headers,
		Attrs: map[string]string{
			attrHTTPStatus: "200",
		},
		Flags:   flags,
		Payload: payload,
	}

	streaming := spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)
	if !streaming {
		okTrailers := message.Metadata{"grpc-status": []string{"0"}}
		if isWeb {
			pkt.Extra = []*transport.Packet{
				{
					Flags:   envelope5.FlagGRPCWebTrailer,
					Payload: encodeGRPCWebTrailers(okTrailers),
				},
			}
		} else {
			pkt.Trailers = okTrailers
		}
	}
	return pkt, nil
}

func (c EnvelopeCodec) EncodeStreamEnd(_ context.Context, ps transport.PacketStream, headWritten bool, streamErr error, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	isWeb := c.p != nil && c.p.webMode
	var reqCT string
	if ps != nil {
		reqCT = ps.Head().Headers.Get("content-type")
		if isGRPCWebContentType(reqCT) {
			isWeb = true
		}
	}
	_, respCT, _ := c.responseSerializerAndCT(reqCT, isWeb, reg)

	trailers := message.Metadata{"grpc-status": []string{"0"}}
	if streamErr != nil {
		trailers = encodeErrorTrailers(streamErr)
	}

	if isWeb {
		var hdrs message.Metadata
		if !headWritten {
			hdrs = message.Metadata{"content-type": []string{respCT}}
		}
		return &transport.Packet{
			Headers: hdrs,
			Attrs:   map[string]string{attrHTTPStatus: "200"},
			Flags:   envelope5.FlagGRPCWebTrailer,
			Payload: encodeGRPCWebTrailers(trailers),
		}, nil
	}

	if !headWritten {
		hdrs := message.Metadata{"content-type": []string{respCT}}
		for k, vals := range trailers {
			hdrs[k] = append([]string(nil), vals...)
		}
		return &transport.Packet{
			Headers: hdrs,
			Attrs: map[string]string{
				attrHTTPStatus:       "200",
				attrHTTPTrailersOnly: "true",
			},
		}, nil
	}
	return &transport.Packet{
		Attrs:    map[string]string{attrHTTPSkipEmpty: "true"},
		Trailers: trailers,
	}, nil
}

func (c EnvelopeCodec) PrepareStreamHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry, head *transport.StreamHead) error {
	if head == nil {
		return nil
	}
	svc, meth := resolveTargetServiceMethod(env, spec)
	if svc != "" && meth != "" {
		head.Path = "/" + svc + "/" + meth
	}
	head.Method = "POST"
	if head.Headers == nil {
		head.Headers = make(message.Metadata)
	}
	if head.Attrs == nil {
		head.Attrs = make(map[string]string)
	}
	head.Headers.Set("content-type", c.p.outboundContentType(reg))
	if !c.p.webMode {
		head.Headers.Set("te", "trailers")
		if c.p.forceH2C {
			head.Attrs[attrHTTPH2C] = "true"
		}
	}
	head.Headers.Set("grpc-accept-encoding", "gzip,identity")
	if head.Headers.Get("user-agent") == "" {
		head.Headers.Set("user-agent", "argos-grpc/0.1")
	}
	if comp := c.outboundCompressor(env, reg); comp != "" {
		head.Headers.Set("grpc-encoding", comp)
	}
	applyOutboundTimeout(ctx, env, head.Headers)
	if env != nil {
		copyUserHeaders(env.Meta, head.Headers)
	}
	return nil
}

func (c EnvelopeCodec) EncodeRequest(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	svc, meth := resolveTargetServiceMethod(env, spec)
	headers := make(message.Metadata)
	headers.Set("content-type", c.p.outboundContentType(reg))
	if !c.p.webMode {
		headers.Set("te", "trailers")
	}
	headers.Set("grpc-accept-encoding", "gzip,identity")
	headers.Set("user-agent", "argos-grpc/0.1")
	applyOutboundTimeout(ctx, env, headers)
	if env != nil {
		copyUserHeaders(env.Meta, headers)
	}

	ser := c.clientSerializer(reg)
	var payload []byte
	if env != nil && env.Body != nil {
		var err error
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	} else if env != nil && len(env.Raw) > 0 {
		payload = slices.Clone(env.Raw)
	}

	var flags uint8
	if compName := c.outboundCompressor(env, reg); compName != "" && len(payload) > 0 && reg != nil {
		if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
			compressed, err := comp.Compress(payload)
			if err != nil {
				return nil, err
			}
			payload = compressed
			flags |= envelope5.FlagCompressed
			headers.Set("grpc-encoding", comp.Name())
		}
	}

	attrs := map[string]string{
		attrHTTPMethod: "POST",
		attrHTTPPath:   "/" + svc + "/" + meth,
	}
	if !c.p.webMode && c.p.forceH2C {
		attrs[attrHTTPH2C] = "true"
	}

	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Flags:   flags,
		Payload: payload,
	}, nil
}

func (c EnvelopeCodec) DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	streaming := spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)

	if pkt != nil && pkt.Flags&envelope5.FlagGRPCWebTrailer != 0 {
		wt := parseGRPCWebTrailers(pkt.Payload)
		if err := statusErrorFromMeta(wt, 200); err != nil {
			return nil, err
		}
		if streaming {
			return nil, io.EOF
		}
		return nil, errors.New(errors.CodeInternal, "gRPC-Web unary response contained no message").
			WithDomain(errors.DomainProtocol)
	}

	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{Headers: pkt.Headers, Attrs: pkt.Attrs}
	}

	httpStatus := parseHTTPStatus(head.Attrs[attrHTTPStatus])
	if err := statusErrorFromMeta(head.Headers, httpStatus); err != nil {
		return nil, err
	}

	var payload []byte
	var flags uint8
	if pkt != nil {
		payload = pkt.Payload
		flags = pkt.Flags
	}
	if flags&envelope5.FlagCompressed != 0 {
		enc := head.Headers.Get("grpc-encoding")
		if enc == "" && pkt != nil {
			enc = pkt.Headers.Get("grpc-encoding")
		}
		if enc == "" || strings.EqualFold(enc, "identity") {
			return nil, errors.New(errors.CodeInvalidArgument, "gRPC response compressed without grpc-encoding").
				WithDomain(errors.DomainProtocol)
		}
		comp, ok := reg.ResolveCompressor(enc)
		if !ok {
			return nil, errors.Newf(errors.CodeUnimplemented, "unsupported response grpc-encoding %q", enc).
				WithDomain(errors.DomainProtocol)
		}
		if len(payload) > 0 {
			var err error
			payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
			if err != nil {
				return nil, err
			}
		}
	}

	ct := head.Headers.Get("content-type")
	if ct == "" {
		ct = c.p.outboundContentType(reg)
	}
	ser, err := resolveGRPCSerializer(ct, reg)
	if err != nil {
		return nil, err
	}

	var body any
	if spec != nil && spec.NewResponse != nil {
		target := spec.NewResponse()
		if err := ser.Unmarshal(payload, target); err != nil {
			return nil, err
		}
		body = target
	} else if len(payload) > 0 {
		m := make(map[string]any)
		if err := ser.Unmarshal(payload, &m); err != nil {
			return nil, err
		}
		body = m
	}

	meta := head.Headers.Clone()
	if meta == nil {
		meta = make(message.Metadata)
	}

	// Unary requests must drain trailing HTTP/2 trailers or 0x80 gRPC-Web frames so
	// trailing grpc-status errors are never dropped after the data frame arrives.
	if !streaming {
		if ps != nil {
			var webTrl message.Metadata
			for {
				extra, rErr := ps.ReadPacket(ctx)
				if rErr == io.EOF {
					break
				}
				if rErr != nil {
					return nil, rErr
				}
				if extra == nil {
					continue
				}
				if extra.Flags&envelope5.FlagGRPCWebTrailer != 0 {
					webTrl = parseGRPCWebTrailers(extra.Payload)
					continue
				}
				// A unary response carries exactly one message; a second data
				// frame is a cardinality violation (matches grpc-go).
				return nil, errors.New(errors.CodeInternal,
					"cardinality violation: received more than one message for a unary gRPC response").
					WithDomain(errors.DomainProtocol)
			}
			trl := ps.Trailers()
			for k, vals := range trl {
				meta[k] = append([]string(nil), vals...)
			}
			for k, vals := range webTrl {
				meta[k] = append([]string(nil), vals...)
			}
			if len(webTrl) > 0 {
				if err := statusErrorFromMeta(webTrl, httpStatus); err != nil {
					return nil, err
				}
			} else if len(trl) > 0 {
				if err := statusErrorFromMeta(trl, httpStatus); err != nil {
					return nil, err
				}
			} else if st := head.Headers.Get("grpc-status"); st != "" {
				if err := statusErrorFromMeta(head.Headers, httpStatus); err != nil {
					return nil, err
				}
			} else {
				return nil, errors.New(errors.CodeUnknown, "missing grpc-status trailer in gRPC unary response").
					WithDomain(errors.DomainProtocol)
			}
		} else if pkt != nil {
			if len(pkt.Trailers) > 0 {
				if err := statusErrorFromMeta(pkt.Trailers, httpStatus); err != nil {
					return nil, err
				}
			} else if pkt.Headers.Get("grpc-status") != "" {
				if err := statusErrorFromMeta(pkt.Headers, httpStatus); err != nil {
					return nil, err
				}
			}
		}
	}

	var svcName, methName string
	var pat message.Pattern = message.PatternUnary
	if spec != nil && spec.Operation != nil {
		svcName = spec.Operation.Service
		methName = spec.Operation.Name
		pat = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	return &message.Envelope{
		Service: svcName,
		Method:  methName,
		Pattern: pat,
		Meta:    meta,
		Body:    body,
		Raw:     slices.Clone(payload),
	}, nil
}

func (c EnvelopeCodec) HandleEOF(_ context.Context, ps transport.PacketStream, spec *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	if ps == nil {
		return nil, nil
	}
	head := ps.Head()
	httpStatus := parseHTTPStatus(head.Attrs[attrHTTPStatus])
	trl := ps.Trailers()

	if len(trl) > 0 {
		if err := statusErrorFromMeta(trl, httpStatus); err != nil {
			return nil, err
		}
		if st := trl.Get("grpc-status"); st == "0" {
			if spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern) {
				return nil, nil
			}
			return nil, errors.New(errors.CodeInternal, "gRPC unary response ended without message").
				WithDomain(errors.DomainProtocol)
		}
	}

	if st := head.Headers.Get("grpc-status"); st != "" {
		if err := statusErrorFromMeta(head.Headers, httpStatus); err != nil {
			return nil, err
		}
		if spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern) {
			return nil, nil
		}
		return nil, errors.New(errors.CodeInternal, "gRPC unary response ended without message").
			WithDomain(errors.DomainProtocol)
	}

	if httpStatus != 0 && httpStatus != 200 {
		return nil, errors.Newf(httpStatusToGRPCCode(httpStatus), "gRPC HTTP status %d", httpStatus).
			WithDomain(errors.DomainProtocol)
	}
	return nil, errors.New(errors.CodeUnknown, "gRPC stream ended without grpc-status trailer").
		WithDomain(errors.DomainProtocol)
}

func (c EnvelopeCodec) responseSerializerAndCT(reqCT string, isWeb bool, reg *codec.Registry) (codec.Serializer, string, error) {
	norm := mediaType(reqCT)
	if norm == "" {
		respCT := c.p.outboundContentType(reg)
		ser, err := resolveGRPCSerializer(respCT, reg)
		return ser, respCT, err
	}
	ser, err := resolveGRPCSerializer(norm, reg)
	if err != nil {
		return nil, norm, err
	}
	return ser, norm, nil
}

func (c EnvelopeCodec) clientSerializer(reg *codec.Registry) codec.Serializer {
	if reg != nil {
		if s, ok := reg.ResolveSerializer("application/" + c.p.outboundCodecName(reg)); ok {
			return s
		}
		if reg.DefaultSerializer != nil {
			return reg.DefaultSerializer
		}
	}
	return jsoncodec.Serializer{}
}

func (c EnvelopeCodec) outboundCompressor(env *message.Envelope, reg *codec.Registry) string {
	if env != nil {
		if enc := strings.TrimSpace(env.Meta.Get("grpc-encoding")); enc != "" {
			if reg != nil {
				if _, ok := reg.ResolveCompressor(enc); ok {
					return enc
				}
			}
		}
	}
	if c.p != nil && c.p.compressorName != "" && reg != nil {
		if _, ok := reg.ResolveCompressor(c.p.compressorName); ok {
			return c.p.compressorName
		}
	}
	return ""
}

func (c EnvelopeCodec) selectResponseCompressor(env *message.Envelope, acceptEnc string) string {
	desired := ""
	if env != nil {
		desired = strings.ToLower(strings.TrimSpace(env.Meta.Get("grpc-encoding")))
	}
	if desired == "" && c.p != nil {
		desired = c.p.compressorName
	}
	if desired == "" || desired == "identity" {
		return ""
	}
	if acceptEnc == "" || acceptsEncoding(acceptEnc, desired) {
		return desired
	}
	return ""
}

func acceptsEncoding(header, target string) bool {
	for _, part := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(part), target) {
			return true
		}
	}
	return false
}

func resolveGRPCSerializer(ct string, reg *codec.Registry) (codec.Serializer, error) {
	mt := mediaType(ct)
	if mt == "" || mt == "application/grpc" || mt == "application/grpc-web" {
		if reg != nil {
			if s, ok := reg.ResolveSerializer("application/proto"); ok {
				return s, nil
			}
			if reg.DefaultSerializer != nil {
				return reg.DefaultSerializer, nil
			}
		}
		return jsoncodec.Serializer{}, nil
	}
	if reg != nil {
		if s, ok := reg.ResolveSerializer(mt); ok {
			return s, nil
		}
	}
	if strings.HasSuffix(mt, "+json") {
		return jsoncodec.Serializer{}, nil
	}
	return nil, errors.Newf(errors.CodeUnimplemented, "unsupported gRPC content-type %q", ct).
		WithDomain(errors.DomainProtocol)
}

func mediaType(ct string) string {
	base, _, _ := strings.Cut(ct, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

func isGRPCWebContentType(ct string) bool {
	mt := mediaType(ct)
	return mt == "application/grpc-web" || strings.HasPrefix(mt, "application/grpc-web+")
}

func splitFullMethod(path string) (string, string) {
	trimmed := strings.TrimPrefix(path, "/")
	svc, meth, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "", ""
	}
	return svc, meth
}

func resolveTargetServiceMethod(env *message.Envelope, spec *contract.OperationSpec) (string, string) {
	if spec != nil && spec.Operation != nil {
		return spec.Operation.Service, spec.Operation.Name
	}
	if env != nil {
		return env.Service, env.Method
	}
	return "", ""
}

func sanitizeInboundMeta(hdrs message.Metadata) message.Metadata {
	out := make(message.Metadata)
	for k, vals := range hdrs {
		lk := strings.ToLower(k)
		out[lk] = append([]string(nil), vals...)
	}
	return out
}

func validateInboundBinaryHeaders(md message.Metadata) error {
	for k, vals := range md {
		if !binmeta.IsBinaryKey(k) {
			continue
		}
		norm := make([]string, 0, len(vals))
		for _, v := range vals {
			raw, err := binmeta.DecodeValue(v)
			if err != nil {
				return errors.Wrap(errors.CodeInvalidArgument, "invalid binary header "+k, err).
					WithDomain(errors.DomainProtocol)
			}
			norm = append(norm, binmeta.EncodeValue(raw))
		}
		md[k] = norm
	}
	return nil
}

func copyUserHeaders(src, dst message.Metadata) {
	for k, vals := range src {
		lk := strings.ToLower(k)
		if isReservedHeader(lk) {
			continue
		}
		if binmeta.IsBinaryKey(lk) {
			norm := make([]string, 0, len(vals))
			for _, v := range vals {
				if raw, err := binmeta.DecodeValue(v); err == nil {
					norm = append(norm, binmeta.EncodeValue(raw))
				} else {
					norm = append(norm, binmeta.EncodeValue([]byte(v)))
				}
			}
			dst[lk] = norm
			continue
		}
		dst[lk] = append([]string(nil), vals...)
	}
}

// copyResponseHeaders copies user metadata into response headers, dropping
// reserved headers plus credentials and request-only headers. reqHeaders are
// the inbound request headers: Set-Cookie values that came from the request
// (clients never legitimately send them) are never echoed back, while
// handler-set cookies still propagate.
func copyResponseHeaders(src, dst, reqHeaders message.Metadata) {
	reqCookies := reqHeaders.Values("set-cookie")
	filtered := make(message.Metadata, len(src))
	for k, vals := range src {
		lk := strings.ToLower(k)
		if isRequestOnlyHeader(lk) {
			continue
		}
		if lk == "set-cookie" && len(reqCookies) > 0 {
			vals = slices.DeleteFunc(slices.Clone(vals), func(v string) bool { return slices.Contains(reqCookies, v) })
			if len(vals) == 0 {
				continue
			}
		}
		filtered[k] = vals
	}
	copyUserHeaders(filtered, dst)
}

// isReservedHeader reports protocol-owned, hop-by-hop and framing headers
// that must never be copied from user metadata in either direction.
func isReservedHeader(k string) bool {
	if strings.HasPrefix(k, ":") || strings.HasPrefix(k, "grpc-") || strings.HasPrefix(k, "x-argos-") || strings.HasPrefix(k, "proxy-") {
		return true
	}
	switch k {
	case "content-type", "content-length", "content-encoding", "te", "host", "user-agent",
		"connection", "keep-alive", "trailer", "transfer-encoding", "upgrade", "accept-encoding":
		return true
	}
	return false
}

// isRequestOnlyHeader reports request credentials and proxy/negotiation
// headers that must not be reflected into responses.
func isRequestOnlyHeader(k string) bool {
	switch k {
	case "authorization", "proxy-authorization", "cookie", "forwarded":
		return true
	}
	return strings.HasPrefix(k, "x-forwarded-") || strings.HasPrefix(k, "accept")
}

func applyInboundTimeout(hdrs, target message.Metadata) error {
	raw := hdrs.Get("grpc-timeout")
	if raw == "" {
		return nil
	}
	d, err := parseGRPCTimeout(raw)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "invalid grpc-timeout header", err).
			WithDomain(errors.DomainProtocol)
	}
	if d <= 0 {
		return errors.New(errors.CodeDeadlineExceeded, "gRPC request timeout already expired").
			WithDomain(errors.DomainProtocol)
	}
	ms := max(int64(1), d.Milliseconds())
	target.Set(message.MetaDeadline, strconv.FormatInt(ms, 10))
	return nil
}

func applyOutboundTimeout(ctx context.Context, env *message.Envelope, dst message.Metadata) {
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			dst.Set("grpc-timeout", formatGRPCTimeout(time.Until(dl)))
			return
		}
	}
	if env != nil {
		if raw := env.Meta.Get(message.MetaDeadline); raw != "" {
			if ms, err := strconv.ParseInt(raw, 10, 64); err == nil {
				dst.Set("grpc-timeout", formatGRPCTimeout(time.Duration(ms)*time.Millisecond))
			}
		}
	}
}

func encodeErrorTrailers(err error) message.Metadata {
	ae := errors.From(err)
	trl := make(message.Metadata)
	trl.Set("grpc-status", strconv.Itoa(int(ae.Code)))
	if ae.Message != "" {
		trl.Set("grpc-message", percentEncodeMessage(ae.Message))
	}
	if len(ae.Details) > 0 {
		if raw := encodeStatusDetails(ae); len(raw) > 0 {
			trl.Set("grpc-status-details-bin", binmeta.EncodeValue(raw))
		}
	}
	return trl
}

func statusErrorFromMeta(md message.Metadata, httpStatus int) error {
	rawCode := strings.TrimSpace(md.Get("grpc-status"))
	if rawCode == "" {
		if httpStatus != 0 && httpStatus != 200 {
			return errors.Newf(httpStatusToGRPCCode(httpStatus), "gRPC HTTP status %d", httpStatus).
				WithDomain(errors.DomainProtocol)
		}
		return nil
	}
	codeInt, err := strconv.Atoi(rawCode)
	if err != nil {
		return errors.Newf(errors.CodeUnknown, "invalid grpc-status %q", rawCode).
			WithDomain(errors.DomainProtocol)
	}
	if codeInt < int(errors.CodeOK) || codeInt > int(errors.CodeUnauthenticated) {
		// Out-of-range status codes map to UNKNOWN per the gRPC spec.
		return errors.Newf(errors.CodeUnknown, "invalid grpc-status %q", rawCode).
			WithDomain(errors.DomainProtocol)
	}
	code := errors.Code(codeInt)
	if code == errors.CodeOK {
		return nil
	}

	msg := percentDecodeMessage(md.Get("grpc-message"))
	var details []errors.Detail
	if detBin := md.Get("grpc-status-details-bin"); detBin != "" {
		if raw, err := binmeta.DecodeValue(detBin); err == nil {
			if stCode, stMsg, stDetails, decErr := decodeStatusDetails(raw); decErr == nil {
				if stCode > errors.CodeOK && stCode <= errors.CodeUnauthenticated {
					code = stCode
				}
				if msg == "" && stMsg != "" {
					msg = stMsg
				}
				details = stDetails
			}
		}
	}
	ae := errors.New(code, msg).WithDomain(errors.DomainBusiness)
	if len(details) > 0 {
		ae = ae.WithDetails(details...)
	}
	return ae
}

func parseHTTPStatus(raw string) int {
	if raw == "" {
		return 0
	}
	n, _ := strconv.Atoi(raw)
	return n
}

func httpStatusToGRPCCode(status int) errors.Code {
	switch status {
	case 400:
		return errors.CodeInternal
	case 401:
		return errors.CodeUnauthenticated
	case 403:
		return errors.CodePermissionDenied
	case 404:
		return errors.CodeUnimplemented
	case 429, 502, 503, 504:
		return errors.CodeUnavailable
	default:
		return errors.CodeUnknown
	}
}

func isStreamingPattern(p contract.Pattern) bool {
	return p == contract.PatternServerStream || p == contract.PatternClientStream || p == contract.PatternBidiStream
}

// acceptsMultipleRequests reports whether the RPC may carry more than one
// request message (client/bidi streaming). Unknown specs are not restricted.
func acceptsMultipleRequests(spec *contract.OperationSpec) bool {
	if spec == nil || spec.Operation == nil {
		return true
	}
	p := spec.Operation.Pattern
	return p == contract.PatternClientStream || p == contract.PatternBidiStream
}
