// Package connectcodec implements native Connect RPC (Unary POST, idempotent Unary GET,
// and 5-byte envelope Connect Streaming with EndStreamResponse framing) using zero
// third-party RPC dependencies.
package connectcodec

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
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
	"github.com/argos-io/argos/plugin/framer/wholebody"
)

const (
	attrHTTPMethod = "http.method"
	attrHTTPPath   = "http.path"
	attrHTTPQuery  = "http.query"
	attrHTTPStatus = "http.status"
	attrHTTPNoBody = "http.no_body"
	attrHTTPH2C    = "http.h2c"

	typeGoogleAPIsPrefix = "type.googleapis.com/"
)

// Option configures a Connect RPC Protocol instance.
type Option func(*Protocol)

// WithRegistry sets a custom codec.Registry (defaulting to json + gzip, or proto when provided).
func WithRegistry(reg *codec.Registry) Option {
	return func(p *Protocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithCodecName selects the preferred outbound serializer subtype ("proto" or "json").
func WithCodecName(name string) Option {
	return func(p *Protocol) {
		p.codecName = strings.ToLower(strings.TrimSpace(name))
	}
}

// WithCompressor configures outbound payload/frame compression (e.g. "gzip").
func WithCompressor(name string) Option {
	return func(p *Protocol) {
		p.compressorName = strings.ToLower(strings.TrimSpace(name))
	}
}

// WithUseGET configures outbound client calls to use Connect Unary GET for idempotent operations.
func WithUseGET(useGET bool) Option {
	return func(p *Protocol) { p.useGET = useGET }
}

// WithForceH2C configures whether outbound streaming Connect client calls request cleartext h2c.
func WithForceH2C(force bool) Option {
	return func(p *Protocol) { p.forceH2C = force }
}

// Protocol implements protocol.Protocol and protocol.HeadFramerProvider for Connect RPC.
type Protocol struct {
	reg            *codec.Registry
	codecName      string
	compressorName string
	useGET         bool
	forceH2C       bool
	codec          EnvelopeCodec
}

var (
	_ protocol.Protocol           = (*Protocol)(nil)
	_ protocol.HeadFramerProvider = (*Protocol)(nil)
)

// NewProtocol constructs a native Connect RPC Protocol with zero third-party RPC dependencies.
func NewProtocol(opts ...Option) *Protocol {
	reg := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	reg.DefaultSerializer = js
	reg.RegisterSerializer(js)
	reg.RegisterCompressor(gzipcodec.Compressor{})

	p := &Protocol{reg: reg}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.codec = EnvelopeCodec{p: p}
	return p
}

func (p *Protocol) Name() string { return "connect" }

func (p *Protocol) Match(head transport.StreamHead) bool {
	ct := mediaType(head.Headers.Get("content-type"))
	if strings.HasPrefix(ct, "application/connect+") {
		return true
	}
	if head.Headers.Get("connect-protocol-version") == "1" {
		return true
	}
	if strings.EqualFold(head.Method, "GET") && queryFirst(head.Query, "connect") == "v1" {
		return true
	}
	if ct == "application/proto" && (head.Method == "" || strings.EqualFold(head.Method, "POST")) && strings.HasPrefix(head.Path, "/") {
		if svc, meth := splitFullMethod(head.Path); svc != "" && meth != "" && !strings.Contains(meth, "/") && svc != "_mcp" {
			return true
		}
	}
	return false
}

func (p *Protocol) NewFramer() transport.Framer {
	return wholebody.New()
}

// NewFramerForHead selects Connect's 5-byte streaming envelope framer when
// Content-Type is application/connect+*, and wholebody HTTP framing for Unary POST/GET.
func (p *Protocol) NewFramerForHead(head transport.StreamHead) transport.Framer {
	if isConnectStreamCT(head.Headers.Get("content-type")) {
		return &connectStreamFramer{}
	}
	return wholebody.New()
}

// attrMsgSeq carries the 1-based ordinal of data frames (or preceding data
// frame count on EndStreamResponse frames) within a Connect streaming call.
const attrMsgSeq = "connect.msg_seq"

var _ transport.ByteStreamFramer = (*connectStreamFramer)(nil)

// connectStreamFramer wraps envelope5.Framer, tracks data frame cardinality,
// and falls back to a bounded raw body read when an HTTP peer replies to a
// streaming request with a non-200 status or non-application/connect+* error payload.
type connectStreamFramer struct {
	envelope5.Framer
	rawDone bool
	msgSeq  int
}

func (f *connectStreamFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	pkt, err := f.Framer.ReadPacket(r, maxBytes)
	if err != nil || pkt == nil {
		return pkt, err
	}
	if pkt.Attrs == nil {
		pkt.Attrs = make(map[string]string, 1)
	}
	if pkt.Flags&envelope5.FlagEndStream != 0 {
		pkt.Attrs[attrMsgSeq] = strconv.Itoa(f.msgSeq)
		return pkt, nil
	}
	f.msgSeq++
	pkt.Attrs[attrMsgSeq] = strconv.Itoa(f.msgSeq)
	return pkt, nil
}

func (f *connectStreamFramer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	r := bs.Reader()
	head := bs.Head()
	httpStatus := parseHTTPStatus(head.Attrs[attrHTTPStatus])
	ct := mediaType(head.Headers.Get("content-type"))
	if (httpStatus != 0 && httpStatus != 200) || (ct != "" && !isConnectStreamCT(ct)) {
		if f.rawDone {
			return nil, io.EOF
		}
		f.rawDone = true
		data, err := io.ReadAll(io.LimitReader(r, int64(maxBytes)+1))
		if err != nil {
			return nil, errors.From(err)
		}
		if len(data) > maxBytes {
			return nil, errors.Newf(errors.CodeResourceExhausted,
				"Connect raw HTTP response size %d exceeds max %d", len(data), maxBytes).
				WithDomain(errors.DomainProtocol)
		}
		if len(data) == 0 {
			return nil, io.EOF
		}
		return &transport.Packet{Payload: data}, nil
	}
	return f.ReadPacket(r, maxBytes)
}

func (p *Protocol) Codec() codec.EnvelopeCodec              { return p.codec }
func (p *Protocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

func (p *Protocol) outboundCodecName(reg *codec.Registry) string {
	if p != nil && p.codecName != "" {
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

type connectErrorWire struct {
	Code    string              `json:"code,omitempty"`
	Message string              `json:"message,omitempty"`
	Details []connectDetailWire `json:"details,omitempty"`
}

type connectDetailWire struct {
	Type  string `json:"type"`
	Value string `json:"value,omitempty"`
	Debug any    `json:"debug,omitempty"`
}

type connectEndStreamWire struct {
	Error    *connectErrorWire   `json:"error,omitempty"`
	Metadata map[string][]string `json:"metadata,omitempty"`
}

// EnvelopeCodec translates between Connect RPC HTTP/Envelope5Packets and message.Envelopes.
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

func (EnvelopeCodec) Name() string { return "connect" }

func (c EnvelopeCodec) ResolveStreamHead(_ context.Context, ps transport.PacketStream, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if ps == nil {
		return nil, nil, nil
	}
	head := ps.Head()
	svc, meth := splitFullMethod(head.Path)
	meta := sanitizeInboundMeta(head.Headers)

	if svc == "_mcp" {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
			errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over Connect").
				WithDomain(errors.DomainProtocol)
	}
	if err := validateInboundBinaryHeaders(meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil, err
	}
	if err := applyInboundTimeout(head.Headers, meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil, err
	}
	if head.Method != "" && !strings.EqualFold(head.Method, "POST") && !strings.EqualFold(head.Method, "GET") {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
			errors.Newf(errors.CodeUnimplemented, "Connect HTTP method %q not allowed", head.Method).
				WithDomain(errors.DomainProtocol)
	}

	var spec *contract.OperationSpec
	pat := message.PatternUnary
	if lookup != nil {
		if svc == "" || meth == "" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "invalid Connect method path %q", head.Path).
					WithDomain(errors.DomainProtocol)
		}
		var ok bool
		spec, ok = lookup.LookupOperation(svc, meth)
		if !ok {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "unknown Connect method %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		if spec != nil && spec.Operation != nil {
			pat = pipeline.MessagePattern(spec.Operation.Pattern)
		}
	}

	if strings.EqualFold(head.Method, "GET") {
		if isConnectStreamCT(head.Headers.Get("content-type")) || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)) {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP GET not permitted for streaming %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		if queryFirst(head.Query, "connect") != "v1" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.New(errors.CodeInvalidArgument, "missing connect=v1 query parameter").
					WithDomain(errors.DomainProtocol)
		}
		if spec != nil && spec.Operation != nil && !isOperationIdempotent(spec.Operation) {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP GET not permitted for non-idempotent %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
	} else if strings.EqualFold(head.Method, "POST") && spec != nil && spec.Operation != nil {
		ct := head.Headers.Get("content-type")
		if isConnectStreamCT(ct) != isStreamingPattern(spec.Operation.Pattern) {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeInvalidArgument, "Connect content-type %q does not match RPC pattern for %s/%s", ct, svc, meth).
					WithDomain(errors.DomainProtocol)
		}
	}

	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    meta,
	}, spec, nil
}

func (c EnvelopeCodec) DecodeRequest(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{
			Method:  pkt.Attrs[attrHTTPMethod],
			Path:    pkt.Attrs[attrHTTPPath],
			Headers: pkt.Headers.Clone(),
		}
		if q := pkt.Attrs[attrHTTPQuery]; q != "" {
			head.Query, _ = url.ParseQuery(q)
		}
	}

	var (
		svc  string
		meth string
		meta message.Metadata
		spec *contract.OperationSpec
	)
	if rh, ok := codec.ResolvedHeadFromContext(ctx); ok {
		svc = rh.Env.Service
		meth = rh.Env.Method
		meta = rh.Env.Meta.Clone()
		if meta == nil {
			meta = make(message.Metadata)
		}
		spec = rh.Spec
		if svc == "_mcp" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over Connect").
					WithDomain(errors.DomainProtocol)
		}
		if head.Method != "" && !strings.EqualFold(head.Method, "POST") && !strings.EqualFold(head.Method, "GET") {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP method %q not allowed", head.Method).
					WithDomain(errors.DomainProtocol)
		}
	} else {
		svc, meth = splitFullMethod(head.Path)
		meta = sanitizeInboundMeta(head.Headers)
		if pkt != nil && len(pkt.Headers) > 0 && len(meta) == 0 {
			meta = sanitizeInboundMeta(pkt.Headers)
		}
		if svc == "_mcp" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over Connect").
					WithDomain(errors.DomainProtocol)
		}
		if head.Method != "" && !strings.EqualFold(head.Method, "POST") && !strings.EqualFold(head.Method, "GET") {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP method %q not allowed", head.Method).
					WithDomain(errors.DomainProtocol)
		}

		if lookup != nil {
			var ok bool
			if svc != "" && meth != "" {
				spec, ok = lookup.LookupOperation(svc, meth)
			}
			if !ok {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
					errors.Newf(errors.CodeUnimplemented, "unknown Connect method %s/%s", svc, meth).
						WithDomain(errors.DomainProtocol)
			}
		}

		if err := validateInboundBinaryHeaders(meta); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}
		if err := applyInboundTimeout(head.Headers, meta); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}
	}

	var (
		payload []byte
		encName string
		ser     codec.Serializer
		err     error
	)

	if strings.EqualFold(head.Method, "GET") {
		if isConnectStreamCT(head.Headers.Get("content-type")) || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)) {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP GET not permitted for streaming %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		if queryFirst(head.Query, "connect") != "v1" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.New(errors.CodeInvalidArgument, "missing connect=v1 query parameter").
					WithDomain(errors.DomainProtocol)
		}
		if spec != nil && spec.Operation != nil && !isOperationIdempotent(spec.Operation) {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect HTTP GET not permitted for non-idempotent %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		encName = strings.ToLower(strings.TrimSpace(queryFirst(head.Query, "encoding")))
		if encName == "" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.New(errors.CodeInvalidArgument, "missing encoding query parameter for Connect GET").
					WithDomain(errors.DomainProtocol)
		}
		ser, err = resolveConnectSerializerByName(encName, reg)
		if err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}

		msgParam := queryFirst(head.Query, "message")
		if queryFirst(head.Query, "base64") == "1" {
			payload, err = decodeURLBase64(msgParam)
			if err != nil {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
					errors.Wrap(errors.CodeInvalidArgument, "invalid base64 message query parameter", err).
						WithDomain(errors.DomainProtocol)
			}
		} else {
			payload = []byte(msgParam)
		}
		if maxRecv := reg.EffectiveMaxRecvSize(); len(payload) > maxRecv {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeResourceExhausted, "Connect GET message size %d exceeds max %d", len(payload), maxRecv).
					WithDomain(errors.DomainProtocol)
		}

		if compName := strings.TrimSpace(queryFirst(head.Query, "compression")); compName != "" && !strings.EqualFold(compName, "identity") {
			comp, ok := reg.ResolveCompressor(compName)
			if !ok {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
					errors.Newf(errors.CodeUnimplemented, "unsupported Connect GET compression %q", compName).
						WithDomain(errors.DomainProtocol)
			}
			if len(payload) > 0 {
				payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
				if err != nil {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
				}
				if maxRecv := reg.EffectiveMaxRecvSize(); len(payload) > maxRecv {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
						errors.Newf(errors.CodeResourceExhausted, "Connect GET decompressed message size %d exceeds max %d", len(payload), maxRecv).
							WithDomain(errors.DomainProtocol)
				}
			}
		}
	} else {
		ct := head.Headers.Get("content-type")
		if pkt != nil && ct == "" {
			ct = pkt.Headers.Get("content-type")
		}
		if spec != nil && spec.Operation != nil && (strings.EqualFold(head.Method, "POST") || ct != "") {
			if isConnectStreamCT(ct) != isStreamingPattern(spec.Operation.Pattern) {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
					errors.Newf(errors.CodeInvalidArgument, "Connect content-type %q does not match RPC pattern for %s/%s", ct, svc, meth).
						WithDomain(errors.DomainProtocol)
			}
		}
		if pkt != nil {
			payload = pkt.Payload
		}
		if isConnectStreamCT(ct) {
			if pkt != nil && pkt.Attrs[attrMsgSeq] != "" && pkt.Attrs[attrMsgSeq] != "1" && !acceptsMultipleRequests(spec) {
				return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
					errors.New(errors.CodeInternal,
						"cardinality violation: received more than one request message for a non-client-streaming Connect method").
						WithDomain(errors.DomainProtocol)
			}
			if pkt != nil && pkt.Flags&envelope5.FlagCompressed != 0 {
				compEnc := head.Headers.Get("connect-content-encoding")
				if compEnc == "" && pkt != nil {
					compEnc = pkt.Headers.Get("connect-content-encoding")
				}
				if compEnc == "" || strings.EqualFold(compEnc, "identity") {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
						errors.New(errors.CodeInvalidArgument, "compressed Connect stream frame missing connect-content-encoding").
							WithDomain(errors.DomainProtocol)
				}
				comp, ok := reg.ResolveCompressor(compEnc)
				if !ok {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
						errors.Newf(errors.CodeUnimplemented, "unsupported connect-content-encoding %q", compEnc).
							WithDomain(errors.DomainProtocol)
				}
				payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
				if err != nil {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
				}
			}
			codecSub := strings.TrimPrefix(mediaType(ct), "application/connect+")
			ser, err = resolveConnectSerializerByName(codecSub, reg)
		} else {
			if compEnc := head.Headers.Get("content-encoding"); compEnc != "" && !strings.EqualFold(compEnc, "identity") {
				comp, ok := reg.ResolveCompressor(compEnc)
				if !ok {
					return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
						errors.Newf(errors.CodeUnimplemented, "unsupported content-encoding %q", compEnc).
							WithDomain(errors.DomainProtocol)
				}
				if len(payload) > 0 {
					payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
					if err != nil {
						return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
					}
				}
			}
			ser, err = resolveConnectUnarySerializer(ct, reg)
		}
		if err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, err
		}
	}

	var body any
	if spec != nil && spec.NewRequest != nil {
		target := spec.NewRequest()
		if err := ser.Unmarshal(payload, target); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, malformedRequestError(err)
		}
		body = target
	} else if len(payload) > 0 {
		m := make(map[string]any)
		if err := ser.Unmarshal(payload, &m); err != nil {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec, malformedRequestError(err)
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
	var reqCT, reqMethod, reqAcceptEnc, reqStreamAcceptEnc string
	var reqQuery url.Values
	if hasReqHead {
		reqMethod = reqHead.Method
		reqCT = reqHead.Headers.Get("content-type")
		reqQuery = reqHead.Query
		reqAcceptEnc = reqHead.Headers.Get("accept-encoding")
		reqStreamAcceptEnc = reqHead.Headers.Get("connect-accept-encoding")
	} else if env != nil {
		reqCT = env.Meta.Get("content-type")
		reqAcceptEnc = env.Meta.Get("accept-encoding")
		reqStreamAcceptEnc = env.Meta.Get("connect-accept-encoding")
	}

	unsupportedMethod := reqMethod != "" && !strings.EqualFold(reqMethod, "POST") && !strings.EqualFold(reqMethod, "GET")
	streaming := !unsupportedMethod && !strings.EqualFold(reqMethod, "GET") &&
		(isConnectStreamCT(reqCT) || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)))
	codecName := c.resolveResponseCodecName(reqMethod, reqCT, reqQuery, reg)

	headers := make(message.Metadata)
	if env != nil {
		copyUserHeaders(env.Meta, headers, true)
	}
	if hasReqHead {
		dropRequestEchoedSetCookie(headers, reqHead.Headers)
	}
	if !streaming && strings.EqualFold(reqMethod, "GET") {
		if !acceptsEncoding(headers.Get("vary"), "Accept-Encoding") {
			headers.Add("vary", "Accept-Encoding")
		}
	}

	if respErr != nil {
		wireErr := encodeConnectError(respErr)
		if streaming {
			headers.Set("content-type", "application/connect+"+codecName)
			endBytes, err := json.Marshal(connectEndStreamWire{Error: wireErr})
			if err != nil {
				return nil, err
			}
			return &transport.Packet{
				Headers: headers,
				Attrs:   map[string]string{attrHTTPStatus: "200"},
				Flags:   envelope5.FlagEndStream,
				Payload: endBytes,
			}, nil
		}

		headers.Set("content-type", "application/json")
		bodyBytes, err := json.Marshal(wireErr)
		if err != nil {
			return nil, err
		}
		status := codeToConnectHTTPStatus(errors.From(respErr).Code)
		if unsupportedMethod && errors.From(respErr).Code == errors.CodeUnimplemented {
			status = 405
			if spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern) {
				headers.Set("allow", "POST")
			} else {
				headers.Set("allow", "POST, GET")
			}
		}
		return &transport.Packet{
			Headers: headers,
			Attrs:   map[string]string{attrHTTPStatus: strconv.Itoa(status)},
			Payload: bodyBytes,
		}, nil
	}

	ser, err := resolveConnectSerializerByName(codecName, reg)
	if err != nil {
		ser = jsoncodec.Serializer{}
		codecName = ser.Name()
	}

	var payload []byte
	if env != nil && env.Body != nil {
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	} else if env != nil && len(env.Raw) > 0 {
		payload = slices.Clone(env.Raw)
	}

	if streaming {
		headers.Set("content-type", "application/connect+"+codecName)
		var flags uint8
		if compName := c.selectResponseCompressor(env, reqStreamAcceptEnc, "connect-content-encoding"); compName != "" && len(payload) > 0 && reg != nil {
			if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
				compressed, cErr := comp.Compress(payload)
				if cErr != nil {
					return nil, cErr
				}
				payload = compressed
				flags |= envelope5.FlagCompressed
				headers.Set("connect-content-encoding", comp.Name())
			}
		}
		return &transport.Packet{
			Headers: headers,
			Attrs:   map[string]string{attrHTTPStatus: "200"},
			Flags:   flags,
			Payload: payload,
		}, nil
	}

	headers.Set("content-type", "application/"+codecName)
	if compName := c.selectResponseCompressor(env, reqAcceptEnc, "content-encoding"); compName != "" && len(payload) > 0 && reg != nil {
		if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
			compressed, cErr := comp.Compress(payload)
			if cErr != nil {
				return nil, cErr
			}
			payload = compressed
			headers.Set("content-encoding", comp.Name())
		}
	}
	return &transport.Packet{
		Headers: headers,
		Attrs:   map[string]string{attrHTTPStatus: "200"},
		Payload: payload,
	}, nil
}

func (c EnvelopeCodec) EncodeStreamEnd(_ context.Context, ps transport.PacketStream, headWritten bool, streamErr error, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	var reqCT string
	if ps != nil {
		reqCT = ps.Head().Headers.Get("content-type")
	}
	codecName := c.resolveResponseCodecName("", reqCT, nil, reg)
	var wire connectEndStreamWire
	if streamErr != nil {
		wire.Error = encodeConnectError(streamErr)
	}
	if ps != nil {
		if trl := ps.Trailers(); len(trl) > 0 {
			if md := encodeEndStreamMetadata(trl); len(md) > 0 {
				wire.Metadata = md
			}
		}
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	var hdrs message.Metadata
	if !headWritten {
		hdrs = message.Metadata{"content-type": []string{"application/connect+" + codecName}}
	}
	return &transport.Packet{
		Headers: hdrs,
		Attrs:   map[string]string{attrHTTPStatus: "200"},
		Flags:   envelope5.FlagEndStream,
		Payload: payload,
	}, nil
}

func encodeEndStreamMetadata(trl message.Metadata) map[string][]string {
	out := make(message.Metadata)
	copyUserHeaders(trl, out, true)
	if len(out) == 0 {
		return nil
	}
	return map[string][]string(out)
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
	codecName := c.p.outboundCodecName(reg)
	head.Headers.Set("content-type", "application/connect+"+codecName)
	head.Headers.Set("connect-protocol-version", "1")
	head.Headers.Set("connect-accept-encoding", "gzip")
	if comp := c.outboundCompressor(env, reg); comp != "" {
		head.Headers.Set("connect-content-encoding", comp)
	}
	if c.p != nil && c.p.forceH2C {
		head.Attrs[attrHTTPH2C] = "true"
	}
	applyOutboundTimeout(ctx, env, head.Headers)
	if env != nil {
		copyUserHeaders(env.Meta, head.Headers, false)
	}
	return nil
}

func (c EnvelopeCodec) EncodeRequest(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	svc, meth := resolveTargetServiceMethod(env, spec)
	codecName := c.p.outboundCodecName(reg)
	ser, err := resolveConnectSerializerByName(codecName, reg)
	if err != nil {
		ser = jsoncodec.Serializer{}
		codecName = ser.Name()
	}

	var payload []byte
	if env != nil && env.Body != nil {
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	} else if env != nil && len(env.Raw) > 0 {
		payload = slices.Clone(env.Raw)
	}

	headers := make(message.Metadata)
	applyOutboundTimeout(ctx, env, headers)
	if env != nil {
		copyUserHeaders(env.Meta, headers, false)
	}

	streaming := (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)) ||
		(env != nil && (env.Pattern == message.PatternServerStream || env.Pattern == message.PatternClientStream || env.Pattern == message.PatternBidiStream))

	if streaming {
		headers.Set("content-type", "application/connect+"+codecName)
		headers.Set("connect-protocol-version", "1")
		headers.Set("connect-accept-encoding", "gzip")
		var flags uint8
		if compName := c.outboundCompressor(env, reg); compName != "" && len(payload) > 0 && reg != nil {
			if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
				compressed, cErr := comp.Compress(payload)
				if cErr != nil {
					return nil, cErr
				}
				payload = compressed
				flags |= envelope5.FlagCompressed
				headers.Set("connect-content-encoding", comp.Name())
			}
		}
		attrs := map[string]string{
			attrHTTPMethod: "POST",
			attrHTTPPath:   "/" + svc + "/" + meth,
		}
		if c.p != nil && c.p.forceH2C {
			attrs[attrHTTPH2C] = "true"
		}
		return &transport.Packet{
			Headers: headers,
			Attrs:   attrs,
			Flags:   flags,
			Payload: payload,
		}, nil
	}

	// Unary GET when enabled & idempotent
	useGET := c.p != nil && c.p.useGET && spec != nil && spec.Operation != nil && isOperationIdempotent(spec.Operation)
	if useGET {
		q := make(url.Values)
		q.Set("connect", "v1")
		q.Set("encoding", codecName)
		compressed := false
		if compName := c.outboundCompressor(env, reg); compName != "" && len(payload) > 0 && reg != nil {
			if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
				cp, cErr := comp.Compress(payload)
				if cErr != nil {
					return nil, cErr
				}
				payload = cp
				q.Set("compression", comp.Name())
				compressed = true
			}
		}
		if codecName != "json" || compressed {
			q.Set("message", base64.RawURLEncoding.EncodeToString(payload))
			q.Set("base64", "1")
		} else {
			q.Set("message", string(payload))
		}
		headers.Set("accept-encoding", "gzip")
		return &transport.Packet{
			Headers: headers,
			Attrs: map[string]string{
				attrHTTPMethod: "GET",
				attrHTTPPath:   "/" + svc + "/" + meth,
				attrHTTPQuery:  q.Encode(),
				attrHTTPNoBody: "true",
			},
		}, nil
	}

	// Unary POST
	headers.Set("content-type", "application/"+codecName)
	headers.Set("connect-protocol-version", "1")
	headers.Set("accept-encoding", "gzip")
	if compName := c.outboundCompressor(env, reg); compName != "" && len(payload) > 0 && reg != nil {
		if comp, ok := reg.ResolveCompressor(compName); ok && comp.Name() != "identity" {
			compressed, cErr := comp.Compress(payload)
			if cErr != nil {
				return nil, cErr
			}
			payload = compressed
			headers.Set("content-encoding", comp.Name())
		}
	}
	return &transport.Packet{
		Headers: headers,
		Attrs: map[string]string{
			attrHTTPMethod: "POST",
			attrHTTPPath:   "/" + svc + "/" + meth,
		},
		Payload: payload,
	}, nil
}

func (c EnvelopeCodec) DecodeResponse(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{Headers: pkt.Headers, Attrs: pkt.Attrs}
	}

	ct := head.Headers.Get("content-type")
	httpStatus := parseHTTPStatus(head.Attrs[attrHTTPStatus])
	streaming := isConnectStreamCT(ct) || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern))

	var payload []byte
	var flags uint8
	if pkt != nil {
		payload = pkt.Payload
		flags = pkt.Flags
	}

	if streaming {
		if httpStatus != 0 && httpStatus != 200 {
			if strings.Contains(mediaType(ct), "json") && len(payload) > 0 {
				var wire connectErrorWire
				if err := json.Unmarshal(payload, &wire); err == nil {
					return nil, decodeConnectError(&wire, httpStatus)
				}
			}
			return nil, connectHTTPError(httpStatus)
		}
		if ct != "" && !isConnectStreamCT(ct) {
			if strings.Contains(mediaType(ct), "json") && len(payload) > 0 {
				var wire connectErrorWire
				if err := json.Unmarshal(payload, &wire); err == nil && (wire.Code != "" || wire.Message != "" || len(wire.Details) > 0) {
					return nil, decodeConnectError(&wire, httpStatus)
				}
			}
			return nil, errors.Newf(errors.CodeUnknown, "unexpected Connect streaming response content-type %q", ct).
				WithDomain(errors.DomainProtocol)
		}
		if flags&envelope5.FlagCompressed != 0 {
			compEnc := head.Headers.Get("connect-content-encoding")
			if compEnc == "" || strings.EqualFold(compEnc, "identity") {
				return nil, errors.New(errors.CodeInvalidArgument, "compressed Connect stream frame missing connect-content-encoding").
					WithDomain(errors.DomainProtocol)
			}
			comp, ok := reg.ResolveCompressor(compEnc)
			if !ok {
				return nil, errors.Newf(errors.CodeUnimplemented, "unsupported connect-content-encoding %q", compEnc).
					WithDomain(errors.DomainProtocol)
			}
			var err error
			payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
			if err != nil {
				return nil, err
			}
		}
		singleResp := spec != nil && spec.Operation != nil &&
			(spec.Operation.Pattern == contract.PatternUnary || spec.Operation.Pattern == contract.PatternClientStream)
		if flags&envelope5.FlagEndStream != 0 {
			var wire connectEndStreamWire
			if len(payload) > 0 {
				if err := json.Unmarshal(payload, &wire); err != nil {
					return nil, errors.Wrap(errors.CodeInternal, "invalid Connect EndStreamResponse", err).
						WithDomain(errors.DomainProtocol)
				}
			}
			if ps != nil && len(wire.Metadata) > 0 {
				trl := make(message.Metadata, len(wire.Metadata))
				for k, vals := range wire.Metadata {
					lk := strings.ToLower(strings.TrimSpace(k))
					if lk != "" {
						trl[lk] = slices.Clone(vals)
					}
				}
				if err := validateInboundBinaryHeaders(trl); err != nil {
					return nil, err
				}
				_ = ps.WriteTrailers(trl)
			}
			if wire.Error != nil {
				return nil, decodeConnectError(wire.Error, httpStatus)
			}
			if singleResp && pkt != nil && pkt.Attrs[attrMsgSeq] == "0" {
				return nil, errors.New(errors.CodeInternal, "Connect Unary/ClientStream ended without response message").
					WithDomain(errors.DomainProtocol)
			}
			return nil, io.EOF
		}
		if singleResp && pkt != nil && pkt.Attrs[attrMsgSeq] != "" && pkt.Attrs[attrMsgSeq] != "1" {
			return nil, errors.New(errors.CodeInternal, "cardinality violation: received more than one response message for Unary/ClientStream Connect RPC").
				WithDomain(errors.DomainProtocol)
		}

		codecSub := strings.TrimPrefix(mediaType(ct), "application/connect+")
		if codecSub == "" {
			codecSub = c.p.outboundCodecName(reg)
		}
		ser, err := resolveConnectSerializerByName(codecSub, reg)
		if err != nil {
			return nil, err
		}
		body, err := unmarshalResponseBody(ser, payload, spec)
		if err != nil {
			return nil, err
		}
		return buildRespEnvelope(head.Headers, payload, body, spec), nil
	}

	// Unary response
	if compEnc := head.Headers.Get("content-encoding"); compEnc != "" && !strings.EqualFold(compEnc, "identity") {
		comp, ok := reg.ResolveCompressor(compEnc)
		if !ok {
			return nil, errors.Newf(errors.CodeUnimplemented, "unsupported response content-encoding %q", compEnc).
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

	if httpStatus != 0 && httpStatus != 200 {
		if strings.Contains(mediaType(ct), "json") && len(payload) > 0 {
			var wire connectErrorWire
			if err := json.Unmarshal(payload, &wire); err == nil {
				return nil, decodeConnectError(&wire, httpStatus)
			}
		}
		return nil, connectHTTPError(httpStatus)
	}

	ser, err := resolveConnectUnarySerializer(ct, reg)
	if err != nil {
		return nil, err
	}
	body, err := unmarshalResponseBody(ser, payload, spec)
	if err != nil {
		return nil, err
	}
	return buildRespEnvelope(head.Headers, payload, body, spec), nil
}

func (c EnvelopeCodec) HandleEOF(_ context.Context, ps transport.PacketStream, spec *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	if ps == nil {
		return nil, nil
	}
	head := ps.Head()
	httpStatus := parseHTTPStatus(head.Attrs[attrHTTPStatus])
	if httpStatus != 0 && httpStatus != 200 {
		return nil, connectHTTPError(httpStatus)
	}
	if isConnectStreamCT(head.Headers.Get("content-type")) || (spec != nil && spec.Operation != nil && isStreamingPattern(spec.Operation.Pattern)) {
		return nil, errors.New(errors.CodeInternal, "Connect stream closed without EndStreamResponse").
			WithDomain(errors.DomainProtocol)
	}
	return nil, nil
}

func (c EnvelopeCodec) resolveResponseCodecName(method, ct string, query url.Values, reg *codec.Registry) string {
	mt := mediaType(ct)
	if strings.HasPrefix(mt, "application/connect+") {
		return strings.TrimPrefix(mt, "application/connect+")
	}
	if strings.EqualFold(method, "GET") {
		if enc := strings.ToLower(strings.TrimSpace(queryFirst(query, "encoding"))); enc != "" {
			return enc
		}
	}
	if strings.HasPrefix(mt, "application/") {
		sub := strings.TrimPrefix(mt, "application/")
		if sub == "proto" || sub == "json" {
			return sub
		}
	}
	return c.p.outboundCodecName(reg)
}

func (c EnvelopeCodec) outboundCompressor(env *message.Envelope, reg *codec.Registry) string {
	if env != nil {
		if enc := strings.TrimSpace(env.Meta.Get("connect-content-encoding")); enc != "" {
			if reg != nil {
				if _, ok := reg.ResolveCompressor(enc); ok {
					return enc
				}
			}
		}
		if enc := strings.TrimSpace(env.Meta.Get("content-encoding")); enc != "" {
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

func (c EnvelopeCodec) selectResponseCompressor(env *message.Envelope, acceptHdr, metaKey string) string {
	desired := ""
	if env != nil {
		desired = strings.ToLower(strings.TrimSpace(env.Meta.Get(metaKey)))
	}
	if desired == "" && c.p != nil {
		desired = c.p.compressorName
	}
	if desired == "" || desired == "identity" {
		return ""
	}
	if acceptHdr == "" || acceptsEncoding(acceptHdr, desired) {
		return desired
	}
	return ""
}

func unmarshalResponseBody(ser codec.Serializer, payload []byte, spec *contract.OperationSpec) (any, error) {
	if spec != nil && spec.NewResponse != nil {
		target := spec.NewResponse()
		if err := ser.Unmarshal(payload, target); err != nil {
			return nil, err
		}
		return target, nil
	}
	if len(payload) > 0 {
		m := make(map[string]any)
		if err := ser.Unmarshal(payload, &m); err != nil {
			return nil, err
		}
		return m, nil
	}
	return nil, nil
}

func buildRespEnvelope(hdrs message.Metadata, payload []byte, body any, spec *contract.OperationSpec) *message.Envelope {
	var svc, meth string
	var pat message.Pattern = message.PatternUnary
	if spec != nil && spec.Operation != nil {
		svc = spec.Operation.Service
		meth = spec.Operation.Name
		pat = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	meta := hdrs.Clone()
	if meta == nil {
		meta = make(message.Metadata)
	}
	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    meta,
		Body:    body,
		Raw:     slices.Clone(payload),
	}
}

func resolveConnectSerializerByName(name string, reg *codec.Registry) (codec.Serializer, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		if reg != nil && reg.DefaultSerializer != nil {
			return reg.DefaultSerializer, nil
		}
		return jsoncodec.Serializer{}, nil
	}
	if reg != nil {
		if s, ok := reg.ResolveSerializer("application/" + name); ok {
			return s, nil
		}
	}
	if name == "json" {
		return jsoncodec.Serializer{}, nil
	}
	return nil, errors.Newf(errors.CodeUnimplemented, "unsupported Connect serializer %q", name).
		WithDomain(errors.DomainProtocol)
}

func resolveConnectUnarySerializer(ct string, reg *codec.Registry) (codec.Serializer, error) {
	mt := mediaType(ct)
	if mt == "" {
		if reg != nil && reg.DefaultSerializer != nil {
			return reg.DefaultSerializer, nil
		}
		return jsoncodec.Serializer{}, nil
	}
	if reg != nil {
		if s, ok := reg.ResolveSerializer(mt); ok {
			return s, nil
		}
	}
	if strings.HasSuffix(mt, "/json") || strings.HasSuffix(mt, "+json") {
		return jsoncodec.Serializer{}, nil
	}
	return nil, errors.Newf(errors.CodeInvalidArgument, "unsupported Connect content-type %q", ct).
		WithDomain(errors.DomainProtocol)
}

func parseConnectTimeoutMs(raw string) (time.Duration, error) {
	if len(raw) == 0 || len(raw) > 10 {
		return 0, errors.Newf(errors.CodeInvalidArgument, "invalid connect-timeout-ms %q", raw).
			WithDomain(errors.DomainProtocol)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, errors.Newf(errors.CodeInvalidArgument, "invalid connect-timeout-ms %q", raw).
				WithDomain(errors.DomainProtocol)
		}
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, errors.Wrap(errors.CodeInvalidArgument, "invalid connect-timeout-ms", err).
			WithDomain(errors.DomainProtocol)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func applyInboundTimeout(hdrs, target message.Metadata) error {
	raw := hdrs.Get("connect-timeout-ms")
	if raw == "" {
		return nil
	}
	d, err := parseConnectTimeoutMs(raw)
	if err != nil {
		return err
	}
	if d <= 0 {
		return errors.New(errors.CodeDeadlineExceeded, "Connect request timeout is 0").
			WithDomain(errors.DomainProtocol)
	}
	ms := max(int64(1), d.Milliseconds())
	target.Set(message.MetaDeadline, strconv.FormatInt(ms, 10))
	return nil
}

func applyOutboundTimeout(ctx context.Context, env *message.Envelope, dst message.Metadata) {
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			ms := time.Until(dl).Milliseconds()
			if ms < 0 {
				ms = 0
			}
			dst.Set("connect-timeout-ms", strconv.FormatInt(ms, 10))
			return
		}
	}
	if env != nil {
		if raw := env.Meta.Get(message.MetaDeadline); raw != "" {
			if ms, err := strconv.ParseInt(raw, 10, 64); err == nil && ms >= 0 {
				dst.Set("connect-timeout-ms", strconv.FormatInt(ms, 10))
			}
		}
	}
}

func encodeConnectError(err error) *connectErrorWire {
	ae := errors.From(err)
	code := ae.Code
	if code == errors.CodeOK {
		code = errors.CodeUnknown
	}
	w := &connectErrorWire{
		Code:    code.String(),
		Message: ae.Message,
	}
	for _, d := range ae.Details {
		dw := connectDetailWire{
			Type:  strings.TrimPrefix(d.Type, typeGoogleAPIsPrefix),
			Debug: d.Debug,
		}
		if len(d.Value) > 0 {
			dw.Value = base64.RawStdEncoding.EncodeToString(d.Value)
		}
		w.Details = append(w.Details, dw)
	}
	return w
}

func decodeConnectError(wire *connectErrorWire, httpStatus int) error {
	if wire == nil {
		return connectHTTPError(httpStatus)
	}
	code, ok := errors.ParseCode(wire.Code)
	fromHTTP := false
	if !ok || code == errors.CodeOK {
		fromHTTP = true
		code = connectHTTPFallbackCode(httpStatus)
		if code == errors.CodeOK {
			code = errors.CodeUnknown
		}
	}
	msg := wire.Message
	if msg == "" && fromHTTP && httpStatus != 0 {
		msg = "Connect HTTP status " + strconv.Itoa(httpStatus)
	}
	ae := errors.New(code, msg).WithDomain(errors.DomainBusiness)
	if fromHTTP && (httpStatus == 502 || httpStatus == 503 || httpStatus == 504) {
		ae = ae.WithRetryable(true)
	}
	for _, d := range wire.Details {
		det := errors.Detail{
			Type: strings.TrimPrefix(d.Type, typeGoogleAPIsPrefix),
		}
		if dm, ok := d.Debug.(map[string]any); ok {
			det.Debug = dm
		} else if d.Debug != nil {
			det.Debug = map[string]any{"value": d.Debug}
		}
		if d.Value != "" {
			if raw, err := base64.RawStdEncoding.DecodeString(d.Value); err == nil {
				det.Value = raw
			} else if raw, err := base64.StdEncoding.DecodeString(d.Value); err == nil {
				det.Value = raw
			}
		}
		ae = ae.WithDetails(det)
	}
	return ae
}

func connectHTTPError(status int) *errors.Error {
	ae := errors.Newf(connectHTTPFallbackCode(status), "Connect HTTP status %d", status).
		WithDomain(errors.DomainProtocol)
	switch status {
	case 502, 503, 504:
		ae = ae.WithRetryable(true)
	}
	return ae
}

func codeToConnectHTTPStatus(code errors.Code) int {
	switch code {
	case errors.CodeCanceled:
		return 499
	case errors.CodeUnknown, errors.CodeInternal, errors.CodeDataLoss:
		return 500
	case errors.CodeInvalidArgument, errors.CodeOutOfRange:
		return 400
	case errors.CodeDeadlineExceeded:
		return 504
	case errors.CodeNotFound:
		return 404
	case errors.CodeUnimplemented:
		return 501
	case errors.CodeAlreadyExists, errors.CodeAborted:
		return 409
	case errors.CodePermissionDenied:
		return 403
	case errors.CodeResourceExhausted:
		return 429
	case errors.CodeFailedPrecondition:
		return 400
	case errors.CodeUnavailable:
		return 503
	case errors.CodeUnauthenticated:
		return 401
	default:
		return 500
	}
}

func connectHTTPFallbackCode(status int) errors.Code {
	switch status {
	case 400:
		return errors.CodeInternal
	case 401:
		return errors.CodeUnauthenticated
	case 403:
		return errors.CodePermissionDenied
	case 404:
		return errors.CodeUnimplemented
	case 409:
		return errors.CodeAborted
	case 412:
		return errors.CodeFailedPrecondition
	case 429, 502, 503, 504:
		return errors.CodeUnavailable
	default:
		return errors.CodeUnknown
	}
}

func mediaType(ct string) string {
	base, _, _ := strings.Cut(ct, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

func isConnectStreamCT(ct string) bool {
	return strings.HasPrefix(mediaType(ct), "application/connect+")
}

func queryFirst(q map[string][]string, key string) string {
	vals := q[key]
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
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

func isOperationIdempotent(op *contract.Operation) bool {
	if op == nil {
		return false
	}
	return op.Idempotent || op.SideEffect == contract.SideEffectReadOnly
}

func isStreamingPattern(p contract.Pattern) bool {
	return p == contract.PatternServerStream || p == contract.PatternClientStream || p == contract.PatternBidiStream
}

func acceptsMultipleRequests(spec *contract.OperationSpec) bool {
	if spec == nil || spec.Operation == nil {
		return true
	}
	p := spec.Operation.Pattern
	return p == contract.PatternClientStream || p == contract.PatternBidiStream
}

func acceptsEncoding(header, target string) bool {
	for _, part := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(part), target) {
			return true
		}
	}
	return false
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

// malformedRequestError classifies a request-body decode failure. Errors that
// already carry a specific canonical code (e.g. RESOURCE_EXHAUSTED or
// INVALID_ARGUMENT from the serializer) are kept; anything else is a client
// error and maps to INVALID_ARGUMENT (HTTP 400 per the Connect spec).
func malformedRequestError(err error) error {
	e := errors.From(err)
	switch e.Code {
	case errors.CodeUnknown, errors.CodeInternal:
		return errors.Wrap(errors.CodeInvalidArgument, "malformed request body", err).
			WithDomain(errors.DomainProtocol)
	}
	return e
}

// dropRequestEchoedSetCookie removes Set-Cookie values that also appear on the
// inbound request: a client-supplied Set-Cookie must never be reflected back
// as a response cookie (e.g. when core encodes an error against the request
// envelope's metadata).
func dropRequestEchoedSetCookie(dst message.Metadata, reqHeaders message.Metadata) {
	vals, ok := dst["set-cookie"]
	if !ok || len(reqHeaders) == 0 {
		return
	}
	reqVals := reqHeaders.Values("set-cookie")
	if len(reqVals) == 0 {
		return
	}
	kept := vals[:0:0]
	for _, v := range vals {
		if !slices.Contains(reqVals, v) {
			kept = append(kept, v)
		}
	}
	if len(kept) == 0 {
		delete(dst, "set-cookie")
		return
	}
	dst["set-cookie"] = kept
}

func copyUserHeaders(src, dst message.Metadata, response bool) {
	for k, vals := range src {
		lk := strings.ToLower(k)
		if isReservedHeader(lk, response) {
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

// isReservedHeader reports headers that must not be copied from user
// metadata: protocol-owned, hop-by-hop and framing headers in both
// directions, plus (for responses) credentials and request-only headers that
// would otherwise be reflected when core encodes an error against the
// request envelope.
func isReservedHeader(k string, response bool) bool {
	if strings.HasPrefix(k, ":") || strings.HasPrefix(k, "x-argos-") || strings.HasPrefix(k, "proxy-") {
		return true
	}
	switch k {
	case "content-type", "content-length", "content-encoding", "accept-encoding",
		"connect-protocol-version", "connect-timeout-ms", "connect-content-encoding",
		"connect-accept-encoding", "host", "user-agent", "connection", "te",
		"keep-alive", "trailer", "transfer-encoding", "upgrade":
		return true
	}
	if response {
		switch k {
		case "authorization", "proxy-authorization", "cookie", "forwarded":
			return true
		}
		if strings.HasPrefix(k, "x-forwarded-") || strings.HasPrefix(k, "accept") {
			return true
		}
	}
	return false
}

func decodeURLBase64(s string) ([]byte, error) {
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.URLEncoding.DecodeString(s)
}

func parseHTTPStatus(raw string) int {
	if raw == "" {
		return 0
	}
	n, _ := strconv.Atoi(raw)
	return n
}
