// Package httpjson implements Argos Stack 2: HTTP/REST with multi-source
// zero-reflection ParamBinder, gzip negotiation, canonical error mapping,
// and Server-Sent Events (SSE) ServerStreaming.
package httpjson

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
	"github.com/argos-io/argos/plugin/framer/sse"
	"github.com/argos-io/argos/plugin/framer/wholebody"
)

const (
	attrHTTPMethod = "http.method"
	attrHTTPPath   = "http.path"
	attrHTTPQuery  = "http.query"
	attrHTTPStatus = "http.status"
	attrHTTPNoBody = "http.no_body"
	attrFraming      = "http.framing"
	framingSSE       = "sse"
	detailHTTPStatus = "argos.http/status"
)

// Option configures the httpjson Protocol.
type Option func(*Protocol)

// WithRegistry sets a custom codec.Registry (defaulting to json + identity/gzip).
func WithRegistry(reg *codec.Registry) Option {
	return func(p *Protocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithClientSSE configures this Protocol instance as an SSE client stream reader.
func WithClientSSE() Option {
	return func(p *Protocol) { p.clientSSE = true }
}

// Protocol implements HTTP/REST + SSE framing and multi-source binding.
type Protocol struct {
	reg       *codec.Registry
	clientSSE bool
	codec     EnvelopeCodec
}

// NewProtocol constructs an httpjson Protocol ready for Server and Client usage.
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
	p.codec = EnvelopeCodec{clientSSE: p.clientSSE}
	return p
}

func (p *Protocol) Name() string { return "httpjson" }

func (p *Protocol) Match(head transport.StreamHead) bool {
	return head.Method != ""
}

func (p *Protocol) NewFramer() transport.Framer {
	return &httpStreamFramer{
		wb:        wholebody.New(),
		clientSSE: p.clientSSE,
	}
}

func (p *Protocol) Codec() codec.EnvelopeCodec              { return p.codec }
func (p *Protocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

var _ transport.ByteStreamFramer = (*httpStreamFramer)(nil)

type httpStreamFramer struct {
	wb        *wholebody.Framer
	clientSSE bool
	bsReader  io.Reader
}

func (f *httpStreamFramer) Name() string { return "httpjson-stream" }

func (f *httpStreamFramer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if f.clientSSE {
		return sse.Framer{}.ReadPacket(r, maxBytes)
	}
	return f.wb.ReadPacket(r, maxBytes)
}

func (f *httpStreamFramer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	if f.bsReader == nil {
		f.bsReader = bs.Reader()
	}
	r := f.bsReader
	if !f.clientSSE {
		return f.wb.ReadPacket(r, maxBytes)
	}
	head := bs.Head()
	rawStatus := strings.TrimSpace(head.Attrs[attrHTTPStatus])
	statusOK := rawStatus == "" || rawStatus == "200"
	ct := strings.ToLower(strings.TrimSpace(head.Headers.Get("content-type")))
	if statusOK && strings.HasPrefix(ct, "text/event-stream") {
		return sse.Framer{}.ReadPacket(r, maxBytes)
	}
	return f.wb.ReadPacket(r, maxBytes)
}

func (f *httpStreamFramer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt != nil && pkt.Attrs[attrFraming] == framingSSE {
		return sse.Framer{}.WritePacket(w, pkt, maxBytes)
	}
	return f.wb.WritePacket(w, pkt, maxBytes)
}

// ErrorBody is the standard HTTP/JSON error payload.
type ErrorBody struct {
	Code        string          `json:"code"`
	Message     string          `json:"message"`
	Retryable   bool            `json:"retryable,omitempty"`
	Remediation string          `json:"remediation,omitempty"`
	Details     []errors.Detail `json:"details,omitempty"`
}

// EnvelopeCodec translates between HTTP/SSE Packets and message.Envelopes.
type EnvelopeCodec struct {
	clientSSE bool
}

var (
	_ codec.EnvelopeCodec      = EnvelopeCodec{}
	_ codec.StreamFinalizer    = EnvelopeCodec{}
	_ codec.StreamHeadPreparer = EnvelopeCodec{}
)

func (EnvelopeCodec) Name() string { return "httpjson" }

func defaultSerializer(reg *codec.Registry) codec.Serializer {
	if reg != nil && reg.DefaultSerializer != nil {
		return reg.DefaultSerializer
	}
	return jsoncodec.Serializer{}
}

func defaultCompressor(reg *codec.Registry) codec.Compressor {
	if reg != nil {
		return reg.DefaultCompressor
	}
	return nil
}

func resolveSerializer(ct string, reg *codec.Registry) (codec.Serializer, bool) {
	if reg != nil {
		return reg.ResolveSerializer(ct)
	}
	if isEmptyOrJSONContentType(ct) {
		return jsoncodec.Serializer{}, true
	}
	return nil, false
}

func isEmptyOrJSONContentType(ct string) bool {
	base, _, _ := strings.Cut(ct, ";")
	mt := strings.ToLower(strings.TrimSpace(base))
	return mt == "" || mt == "application/json" || strings.HasSuffix(mt, "+json")
}

func httpStatusDetail(ae *errors.Error) (int, bool) {
	if ae == nil {
		return 0, false
	}
	for _, d := range ae.Details {
		if d.Type != detailHTTPStatus {
			continue
		}
		if n, err := strconv.Atoi(string(d.Value)); err == nil && n >= 100 && n <= 599 {
			return n, true
		}
	}
	return 0, false
}

func (EnvelopeCodec) DecodeRequest(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{
			Method:  pkt.Attrs[attrHTTPMethod],
			Path:    pkt.Attrs[attrHTTPPath],
			Headers: pkt.Headers,
		}
		if q := pkt.Attrs[attrHTTPQuery]; q != "" {
			head.Query, _ = url.ParseQuery(q)
		}
	}

	var (
		spec         *contract.OperationSpec
		pathParams   map[string]string
		found        bool
		usedFallback bool
	)
	if lookup != nil {
		if head.Method != "" {
			spec, pathParams, found = lookup.MatchHTTPRoute(head.Method, head.Path)
		}
		if !found && (head.Method == "" || strings.EqualFold(head.Method, http.MethodPost)) {
			svc, meth := splitFullMethod(head.Path)
			if svc != "" && meth != "" && svc != "_mcp" && !strings.HasPrefix(svc, "_mcp/") {
				spec, found = lookup.LookupOperation(svc, meth)
				usedFallback = found
			}
		}
	}
	if !found && lookup != nil {
		return &message.Envelope{
				Meta: head.Headers.Clone(),
			}, nil, errors.Newf(errors.CodeNotFound, "no HTTP route matched %s %s", head.Method, head.Path).
				WithDomain(errors.DomainProtocol)
	}

	var payload []byte
	if pkt != nil {
		payload = pkt.Payload
	}
	if usedFallback && len(payload) > 0 && !isEmptyOrJSONContentType(head.Headers.Get("content-type")) {
		return nil, spec, errors.Newf(errors.CodeInvalidArgument, "unsupported content-type %q for POST RPC fallback", head.Headers.Get("content-type")).
			WithDomain(errors.DomainProtocol).
			WithDetails(errors.Detail{Type: detailHTTPStatus, Value: []byte(strconv.Itoa(http.StatusUnsupportedMediaType))})
	}
	if enc := head.Headers.Get("content-encoding"); enc != "" && len(payload) > 0 {
		comp, ok := reg.ResolveCompressor(enc)
		if !ok {
			return nil, spec, errors.Newf(errors.CodeUnimplemented, "unsupported content-encoding %q", enc).
				WithDomain(errors.DomainProtocol)
		}
		var err error
		payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
		if err != nil {
			return nil, spec, err
		}
	}

	ser, ok := resolveSerializer(head.Headers.Get("content-type"), reg)
	if !ok {
		return nil, spec, errors.Newf(errors.CodeInvalidArgument, "unsupported content-type %q", head.Headers.Get("content-type")).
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
		if binder, ok := target.(codec.ParamBinder); ok {
			if err := bindHTTPParams(binder, spec, pathParams, head); err != nil {
				return nil, spec, err
			}
		}
		body = target
	} else {
		m := make(map[string]any)
		if len(payload) > 0 {
			if err := ser.Unmarshal(payload, &m); err != nil {
				return nil, spec, err
			}
		}
		if err := bindHTTPParamsMap(m, spec, pathParams, head); err != nil {
			return nil, spec, err
		}
		body = m
	}

	var svcName, methName string
	var pat message.Pattern = message.PatternUnary
	if spec != nil && spec.Operation != nil {
		svcName = spec.Operation.Service
		methName = spec.Operation.Name
		pat = patternFromContract(spec.Operation.Pattern)
	} else {
		svcName, methName = splitFullMethod(head.Path)
	}

	return &message.Envelope{
		Service: svcName,
		Method:  methName,
		Pattern: pat,
		Meta:    head.Headers.Clone(),
		Body:    body,
		Raw:     payload,
	}, spec, nil
}

func (EnvelopeCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	ser := defaultSerializer(reg)
	headers := make(message.Metadata)
	if env != nil {
		var reqCookies []string
		if ctx != nil {
			if reqHead, ok := transport.StreamHeadFromContext(ctx); ok {
				reqCookies = reqHead.Headers.Values("set-cookie")
			}
		}
		for k, vals := range env.Meta {
			// On error paths core passes the REQUEST envelope; never reflect
			// framing, credential or request-only headers back to the client.
			if isUnsafeResponseHeader(k) {
				continue
			}
			if len(reqCookies) > 0 && strings.EqualFold(k, "set-cookie") {
				// Clients never legitimately send Set-Cookie: drop values that
				// came from the request, keep handler-set cookies.
				vals = slices.DeleteFunc(slices.Clone(vals), func(v string) bool { return slices.Contains(reqCookies, v) })
				if len(vals) == 0 {
					continue
				}
			}
			headers.Set(k, vals...)
		}
	}

	if respErr != nil {
		ae := errors.From(respErr)
		status := CodeToHTTPStatus(ae.Code)
		if s, ok := httpStatusDetail(ae); ok {
			status = s
		}
		headers.Set("content-type", "application/json")
		bodyBytes, err := marshalErrorBody(ae)
		if err != nil {
			return nil, err
		}
		return &transport.Packet{
			Headers: headers,
			Attrs: map[string]string{
				attrHTTPStatus: strconv.Itoa(status),
			},
			Payload: bodyBytes,
		}, nil
	}

	var payload []byte
	if env != nil && env.Body != nil {
		var err error
		payload, err = ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
	}

	attrs := map[string]string{attrHTTPStatus: "200"}
	if spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternServerStream {
		headers.Set("content-type", "text/event-stream")
		headers.Set("cache-control", "no-cache")
		attrs[attrFraming] = framingSSE
		if env != nil {
			if ev := env.Meta.Get("sse.event"); ev != "" {
				attrs["sse.event"] = ev
			}
			if id := env.Meta.Get("sse.id"); id != "" {
				attrs["sse.id"] = id
			}
		}
		return &transport.Packet{
			Headers: headers,
			Attrs:   attrs,
			Payload: payload,
		}, nil
	}

	headers.Set("content-type", ser.ContentType())
	// Only compress when the client advertised support for the encoding via
	// the request Accept-Encoding header (RFC 9110 §12.5.3).
	if comp := defaultCompressor(reg); comp != nil && comp.Name() != "" && comp.Name() != "identity" && len(payload) > 0 && clientAcceptsEncoding(ctx, comp.Name()) {
		compressed, err := comp.Compress(payload)
		if err != nil {
			return nil, err
		}
		payload = compressed
		headers.Set("content-encoding", comp.Name())
		headers.Add("vary", "Accept-Encoding")
	}

	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: payload,
	}, nil
}

// EncodeStreamEnd emits a terminal SSE "event: error" frame when a ServerStream
// fails after response headers have already been committed, or a standard HTTP
// error response when headers have not been written yet.
func (c EnvelopeCodec) EncodeStreamEnd(ctx context.Context, _ transport.PacketStream, headWritten bool, streamErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if streamErr == nil {
		return nil, nil
	}
	if !headWritten {
		return c.EncodeResponse(ctx, nil, streamErr, spec, reg)
	}
	bodyBytes, err := marshalErrorBody(errors.From(streamErr))
	if err != nil {
		return nil, err
	}
	return &transport.Packet{
		Attrs: map[string]string{
			attrFraming: framingSSE,
			"sse.event": "error",
		},
		Payload: bodyBytes,
	}, nil
}

func marshalErrorBody(ae *errors.Error) ([]byte, error) {
	bodyBytes, err := json.Marshal(ErrorBody{
		Code:        ae.Code.String(),
		Message:     ae.Message,
		Retryable:   ae.Retryable,
		Remediation: ae.Remediation,
		Details:     ae.Details,
	})
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "failed to marshal HTTP error body", err).
			WithDomain(errors.DomainProtocol)
	}
	return bodyBytes, nil
}

// clientAcceptsEncoding reports whether the inbound request (from the
// transport.StreamHead stored in ctx by core/server) accepts encoding name.
func clientAcceptsEncoding(ctx context.Context, name string) bool {
	if ctx == nil {
		return false
	}
	head, ok := transport.StreamHeadFromContext(ctx)
	if !ok {
		return false
	}
	return acceptsEncoding(head.Headers.Values("accept-encoding"), name)
}

// acceptsEncoding parses Accept-Encoding values (comma separated, optional
// ;q= weights; q=0 means "not acceptable") and reports whether name or "*"
// is acceptable.
func acceptsEncoding(values []string, name string) bool {
	accepted := false
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			coding, params, _ := strings.Cut(strings.TrimSpace(part), ";")
			coding = strings.TrimSpace(coding)
			if !strings.EqualFold(coding, name) && coding != "*" {
				continue
			}
			q := 1.0
			for _, p := range strings.Split(params, ";") {
				k, val, ok := strings.Cut(strings.TrimSpace(p), "=")
				if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
					if f, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
						q = f
					}
				}
			}
			if strings.EqualFold(coding, name) {
				// An explicit entry for the coding overrides "*".
				return q > 0
			}
			accepted = q > 0
		}
	}
	return accepted
}

// isUnsafeResponseHeader reports whether a metadata key must never be copied
// into HTTP response headers: hop-by-hop and framing headers (owned by the
// transport/codec), credentials and request-only headers that would otherwise
// be reflected when core encodes an error against the request envelope.
func isUnsafeResponseHeader(k string) bool {
	k = strings.ToLower(k)
	switch k {
	case "connection", "keep-alive", "te", "trailer", "transfer-encoding", "upgrade",
		"content-length", "content-encoding", "content-type",
		"host", "authorization", "proxy-authorization", "cookie",
		"forwarded", "user-agent",
		"x-argos-caller", "x-argos-deadline-ms":
		return true
	}
	return strings.HasPrefix(k, ":") ||
		strings.HasPrefix(k, "proxy-") ||
		strings.HasPrefix(k, "x-forwarded-") ||
		strings.HasPrefix(k, "accept")
}

// isHopByHopOrFramingHeader reports headers that must never be copied from
// metadata into an outbound request: hop-by-hop headers (RFC 9110 §7.6.1),
// message framing and body encoding, which the codec/transport set themselves.
func isHopByHopOrFramingHeader(k string) bool {
	switch strings.ToLower(k) {
	case "connection", "keep-alive", "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade",
		"content-length", "content-encoding", "content-type", "host", "accept-encoding":
		return true
	}
	return strings.HasPrefix(k, ":")
}

func (c EnvelopeCodec) PrepareStreamHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry, head *transport.StreamHead) error {
	if head == nil {
		return nil
	}
	if env != nil {
		if env.Body != nil {
			encEnv := env
			if len(env.Meta) == 0 && len(head.Headers) > 0 {
				encEnv = env.Clone()
				encEnv.Meta = head.Headers.Clone()
			}
			pkt, err := c.EncodeRequest(ctx, encEnv, spec, reg)
			if err != nil {
				return err
			}
			if m := pkt.Attrs[attrHTTPMethod]; m != "" {
				head.Method = m
			}
			if p := pkt.Attrs[attrHTTPPath]; p != "" {
				head.Path = p
			}
			if q := pkt.Attrs[attrHTTPQuery]; q != "" {
				if parsed, err := url.ParseQuery(q); err == nil {
					head.Query = parsed
				}
			}
			head.Headers = message.EnsureMetadata(nil)
			for k, vals := range pkt.Headers {
				head.Headers.Set(k, vals...)
			}
			if pkt.Attrs[attrHTTPNoBody] == "true" {
				if head.Attrs == nil {
					head.Attrs = make(map[string]string)
				}
				head.Attrs[attrHTTPNoBody] = "true"
			}
		} else {
			if spec != nil && spec.Operation != nil && spec.Operation.HTTP != nil {
				if spec.Operation.HTTP.Method != "" {
					head.Method = strings.ToUpper(spec.Operation.HTTP.Method)
				}
				if spec.Operation.HTTP.Path != "" {
					head.Path = spec.Operation.HTTP.Path
				}
			} else if head.Path == "" {
				head.Path = env.FullMethod()
			}
			if head.Method == "" {
				head.Method = http.MethodPost
			}
			srcMeta := env.Meta
			if len(srcMeta) == 0 && len(head.Headers) > 0 {
				srcMeta = head.Headers
			}
			cleaned := make(message.Metadata, len(srcMeta))
			for k, vals := range srcMeta {
				if isHopByHopOrFramingHeader(k) {
					continue
				}
				cleaned.Set(k, vals...)
			}
			head.Headers = cleaned
			if head.Method == http.MethodGet || head.Method == http.MethodHead || head.Method == http.MethodDelete {
				if head.Attrs == nil {
					head.Attrs = make(map[string]string)
				}
				head.Attrs[attrHTTPNoBody] = "true"
			}
		}
	}
	head.Headers = message.EnsureMetadata(head.Headers)
	if c.clientSSE || (spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternServerStream) {
		if head.Headers.Get("accept") == "" {
			head.Headers.Set("accept", "text/event-stream")
		}
	}
	if head.Headers.Get("accept-encoding") == "" {
		acceptEnc := "identity"
		if comp := defaultCompressor(reg); comp != nil && comp.Name() != "" && comp.Name() != "identity" {
			acceptEnc = comp.Name()
		}
		head.Headers.Set("accept-encoding", acceptEnc)
	}
	if head.Attrs[attrHTTPNoBody] != "true" && head.Headers.Get("content-type") == "" &&
		(c.clientSSE || (env != nil && env.Body != nil) || (spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternServerStream)) {
		head.Headers.Set("content-type", defaultSerializer(reg).ContentType())
	}
	return nil
}

func (EnvelopeCodec) EncodeRequest(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "httpjson: nil request envelope").WithDomain(errors.DomainProtocol)
	}
	ser := defaultSerializer(reg)

	method := http.MethodPost
	path := env.FullMethod()
	var declaredParams []contract.ParamBinding
	if spec != nil && spec.Operation != nil && spec.Operation.HTTP != nil {
		if spec.Operation.HTTP.Method != "" {
			method = strings.ToUpper(spec.Operation.HTTP.Method)
		}
		if spec.Operation.HTTP.Path != "" {
			path = spec.Operation.HTTP.Path
		}
		declaredParams = spec.Operation.HTTP.Params
	}

	var query url.Values
	var payload []byte
	headers := make(message.Metadata, len(env.Meta))
	for k, vals := range env.Meta {
		// Framing/hop-by-hop headers are owned by the codec and transport; a
		// stale value (e.g. content-encoding from a forwarded message) would
		// otherwise mismatch the actual body encoding.
		if isHopByHopOrFramingHeader(k) {
			continue
		}
		headers.Set(k, vals...)
	}
	attrs := map[string]string{
		attrHTTPMethod: method,
		attrHTTPPath:   path,
	}

	isBodylessMethod := method == http.MethodGet || method == http.MethodHead || method == http.MethodDelete
	if env.Body != nil {
		needsFieldExtraction := len(declaredParams) > 0 || strings.Contains(path, "{") || isBodylessMethod
		raw, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		if needsFieldExtraction {
			var fields map[string]any
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if decErr := dec.Decode(&fields); decErr == nil && fields != nil {
				query = make(url.Values)
				stripped := false
				var outCookies []*http.Cookie

				for _, pb := range declaredParams {
					if pb.Source == contract.ParamBody {
						continue
					}
					fkey, val, ok := lookupParamField(fields, pb)
					if !ok {
						if pb.Source == contract.ParamPath && pb.Required {
							return nil, errors.Newf(errors.CodeInvalidArgument, "missing required path parameter %q", pb.Name).
								WithDomain(errors.DomainProtocol)
						}
						continue
					}
					if pb.Source == contract.ParamPath {
						if val == nil {
							if pb.Required {
								return nil, errors.Newf(errors.CodeInvalidArgument, "missing required path parameter %q", pb.Name).
									WithDomain(errors.DomainProtocol)
							}
							continue
						}
						sv := stringifyParam(val)
						if err := validatePathParamValue(pb.Name, sv); err != nil {
							return nil, err
						}
						updated, err := replacePathParam(path, pb.Name, sv)
						if err != nil {
							return nil, err
						}
						delete(fields, fkey)
						stripped = true
						path = updated
						attrs[attrHTTPPath] = path
						continue
					}
					delete(fields, fkey)
					stripped = true
					if val == nil {
						continue
					}
					if str, isStr := val.(string); isStr && str == "" && !pb.Required {
						continue
					}
					switch pb.Source {
					case contract.ParamQuery:
						for _, sv := range stringifyParamValues(val) {
							query.Add(pb.Name, sv)
						}
					case contract.ParamHeader:
						if !isHopByHopOrFramingHeader(pb.Name) && len(headers.Values(pb.Name)) == 0 {
							headers.Set(pb.Name, stringifyParamValues(val)...)
						}
					case contract.ParamCookie:
						for _, sv := range stringifyParamValues(val) {
							outCookies = append(outCookies, &http.Cookie{Name: pb.Name, Value: sv})
						}
					}
				}

				if len(outCookies) > 0 {
					req := http.Request{Header: make(http.Header, 1)}
					for _, existing := range headers.Values("cookie") {
						if existing != "" {
							req.Header.Add("Cookie", existing)
						}
					}
					for _, c := range outCookies {
						req.AddCookie(c)
					}
					if joined := req.Header.Values("Cookie"); len(joined) > 0 {
						headers.Set("cookie", strings.Join(joined, "; "))
					}
				}

				if strings.Contains(path, "{") {
					var usedPathKeys []string
					var err error
					path, usedPathKeys, err = expandPathTemplate(path, fields)
					if err != nil {
						return nil, err
					}
					attrs[attrHTTPPath] = path
					for _, k := range usedPathKeys {
						delete(fields, k)
						stripped = true
					}
				}

				if isBodylessMethod {
					if len(declaredParams) == 0 {
						for k, v := range fields {
							if v != nil {
								for _, sv := range stringifyParamValues(v) {
									query.Add(k, sv)
								}
							}
						}
					}
					attrs[attrHTTPNoBody] = "true"
				} else if stripped {
					payload, err = json.Marshal(fields)
					if err != nil {
						return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to marshal HTTP request body", err).
							WithDomain(errors.DomainProtocol)
					}
				} else {
					payload = raw
				}
			} else if !isBodylessMethod {
				payload = raw
			} else {
				attrs[attrHTTPNoBody] = "true"
			}
		} else {
			payload = raw
		}
	} else if isBodylessMethod {
		attrs[attrHTTPNoBody] = "true"
	}

	if err := validateExpandedPath(path); err != nil {
		return nil, err
	}

	if len(query) > 0 {
		attrs[attrHTTPQuery] = query.Encode()
	}

	// The HTTP transport runs with DisableCompression: true, so the codec owns
	// Accept-Encoding: advertise exactly the configured compressor (or
	// identity), overriding any stale value carried in metadata (e.g. a
	// forwarded inbound request) that this registry could not decode.
	acceptEnc := "identity"
	if comp := defaultCompressor(reg); comp != nil && comp.Name() != "" && comp.Name() != "identity" {
		acceptEnc = comp.Name()
	}
	headers.Set("accept-encoding", acceptEnc)

	if attrs[attrHTTPNoBody] != "true" {
		headers.Set("content-type", ser.ContentType())
		if comp := defaultCompressor(reg); comp != nil && comp.Name() != "" && comp.Name() != "identity" && len(payload) > 0 {
			compressed, err := comp.Compress(payload)
			if err != nil {
				return nil, err
			}
			payload = compressed
			headers.Set("content-encoding", comp.Name())
		}
	}

	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: payload,
	}, nil
}

func (EnvelopeCodec) DecodeResponse(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	var head transport.StreamHead
	if ps != nil {
		head = ps.Head()
	} else if pkt != nil {
		head = transport.StreamHead{
			Headers: pkt.Headers,
			Attrs:   pkt.Attrs,
		}
	}

	status := http.StatusOK
	rawStatus := head.Attrs[attrHTTPStatus]
	if rawStatus == "" && pkt != nil {
		rawStatus = pkt.Attrs[attrHTTPStatus]
	}
	if rawStatus != "" {
		if parsed, err := strconv.Atoi(rawStatus); err == nil {
			status = parsed
		}
	}

	var payload []byte
	if pkt != nil {
		payload = pkt.Payload
	}
	if enc := head.Headers.Get("content-encoding"); enc != "" && len(payload) > 0 {
		comp, ok := reg.ResolveCompressor(enc)
		if !ok {
			return nil, errors.Newf(errors.CodeUnimplemented, "unsupported response content-encoding %q", enc).
				WithDomain(errors.DomainProtocol)
		}
		var err error
		payload, err = comp.Decompress(payload, reg.EffectiveMaxDecompressedSize())
		if err != nil {
			return nil, err
		}
	}

	if pkt != nil && pkt.Attrs["sse.event"] == "error" {
		var eb ErrorBody
		if len(payload) > 0 && json.Unmarshal(payload, &eb) == nil && (eb.Code != "" || eb.Message != "") {
			code, ok := errors.ParseCode(eb.Code)
			if !ok || code == errors.CodeOK {
				code = errors.CodeInternal
			}
			return nil, errors.New(code, eb.Message).
				WithDomain(errors.DomainBusiness).
				WithRetryable(eb.Retryable).
				WithRemediation(eb.Remediation).
				WithDetails(eb.Details...)
		}
		msg := strings.TrimSpace(string(payload))
		if msg == "" {
			msg = "SSE stream error"
		}
		return nil, errors.New(errors.CodeInternal, msg).WithDomain(errors.DomainProtocol)
	}

	if status >= 400 {
		var eb ErrorBody
		if len(payload) > 0 && json.Unmarshal(payload, &eb) == nil && (eb.Code != "" || eb.Message != "") {
			code, ok := errors.ParseCode(eb.Code)
			if !ok || code == errors.CodeOK {
				code = HTTPStatusToCode(status)
			}
			return nil, errors.New(code, eb.Message).
				WithDomain(errors.DomainBusiness).
				WithRetryable(eb.Retryable).
				WithRemediation(eb.Remediation).
				WithDetails(eb.Details...)
		}
		code := HTTPStatusToCode(status)
		return nil, errors.Newf(code, "HTTP error %d", status).
			WithDomain(errors.DomainProtocol).
			// 502/503/504 mean the request likely never reached a healthy
			// upstream: mark them retryable so governance may retry.
			WithRetryable(code == errors.CodeUnavailable)
	}

	ct := head.Headers.Get("content-type")
	if strings.HasPrefix(strings.ToLower(ct), "text/event-stream") {
		ct = "application/json"
	}
	ser, ok := resolveSerializer(ct, reg)
	if !ok || ser == nil {
		ser = defaultSerializer(reg)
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
		var m map[string]any
		if err := ser.Unmarshal(payload, &m); err == nil {
			body = m
		} else {
			body = payload
		}
	}

	meta := head.Headers.Clone()
	if meta == nil {
		meta = make(message.Metadata)
	}
	if pkt != nil && len(pkt.Attrs) > 0 {
		if ev := pkt.Attrs["sse.event"]; ev != "" {
			meta.Set("sse.event", ev)
		}
		if id := pkt.Attrs["sse.id"]; id != "" {
			meta.Set("sse.id", id)
		}
	}

	return &message.Envelope{
		Meta: meta,
		Body: body,
		Raw:  payload,
	}, nil
}

// CodeToHTTPStatus maps Argos canonical error codes to standard HTTP status codes.
func CodeToHTTPStatus(c errors.Code) int {
	switch c {
	case errors.CodeOK:
		return http.StatusOK
	case errors.CodeInvalidArgument, errors.CodeOutOfRange:
		return http.StatusBadRequest
	case errors.CodeUnauthenticated:
		return http.StatusUnauthorized
	case errors.CodePermissionDenied:
		return http.StatusForbidden
	case errors.CodeNotFound:
		return http.StatusNotFound
	case errors.CodeAlreadyExists, errors.CodeAborted:
		return http.StatusConflict
	case errors.CodeFailedPrecondition:
		return http.StatusPreconditionFailed
	case errors.CodeResourceExhausted:
		return http.StatusTooManyRequests
	case errors.CodeCanceled:
		return 499
	case errors.CodeUnimplemented:
		return http.StatusNotImplemented
	case errors.CodeUnavailable:
		return http.StatusServiceUnavailable
	case errors.CodeDeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// HTTPStatusToCode maps standard HTTP error codes back to Argos canonical error codes.
func HTTPStatusToCode(status int) errors.Code {
	switch status {
	case http.StatusBadRequest:
		return errors.CodeInvalidArgument
	case http.StatusUnauthorized:
		return errors.CodeUnauthenticated
	case http.StatusForbidden:
		return errors.CodePermissionDenied
	case http.StatusNotFound:
		return errors.CodeNotFound
	case http.StatusConflict:
		return errors.CodeAlreadyExists
	case http.StatusPreconditionFailed:
		return errors.CodeFailedPrecondition
	case http.StatusTooManyRequests:
		return errors.CodeResourceExhausted
	case 499:
		return errors.CodeCanceled
	case http.StatusNotImplemented:
		return errors.CodeUnimplemented
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		// Per the gRPC HTTP-to-status mapping, gateway errors are transient
		// availability failures (the request may not have reached the server).
		return errors.CodeUnavailable
	default:
		return errors.CodeInternal
	}
}

func bindHTTPParams(binder codec.ParamBinder, spec *contract.OperationSpec, pathParams map[string]string, head transport.StreamHead) error {
	if spec != nil && spec.Operation != nil && spec.Operation.HTTP != nil && len(spec.Operation.HTTP.Params) > 0 {
		// Pass 1: bind declared non-path parameters (header, cookie, query) so
		// undeclared query/headers can never override body fields.
		for _, pb := range spec.Operation.HTTP.Params {
			if pb.Source == contract.ParamPath {
				continue
			}
			vals := extractParamValues(pb.Source, pb.Name, pathParams, head)
			if len(vals) == 0 && pb.Required {
				return errors.Newf(errors.CodeInvalidArgument, "missing required %s parameter %q", pb.Source.String(), pb.Name).
					WithRemediation("Provide the required " + pb.Source.String() + " parameter " + pb.Name + ".")
			}
			if len(vals) > 0 {
				if err := binder.BindParam(pb.Source, pb.Name, vals); err != nil {
					return errors.Wrap(errors.CodeInvalidArgument, "invalid parameter "+pb.Name, err)
				}
			}
		}
		// Pass 2: bind declared path parameters last so path always wins on conflict.
		for _, pb := range spec.Operation.HTTP.Params {
			if pb.Source != contract.ParamPath {
				continue
			}
			vals := extractParamValues(contract.ParamPath, pb.Name, pathParams, head)
			if len(vals) == 0 && pb.Required {
				return errors.Newf(errors.CodeInvalidArgument, "missing required %s parameter %q", pb.Source.String(), pb.Name).
					WithRemediation("Provide the required " + pb.Source.String() + " parameter " + pb.Name + ".")
			}
			if len(vals) > 0 {
				if err := binder.BindParam(contract.ParamPath, pb.Name, vals); err != nil {
					return errors.Wrap(errors.CodeInvalidArgument, "invalid parameter "+pb.Name, err)
				}
			}
		}
		return nil
	}

	// When HTTP.Params is omitted, bind only placeholders explicitly matched from
	// the route path template; never let undeclared query/header parameters override
	// fields decoded from the JSON body.
	for k, v := range pathParams {
		if err := binder.BindParam(contract.ParamPath, k, []string{v}); err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "invalid path parameter "+k, err)
		}
	}
	return nil
}

func bindHTTPParamsMap(m map[string]any, spec *contract.OperationSpec, pathParams map[string]string, head transport.StreamHead) error {
	setVals := func(name string, vals []string) {
		if len(vals) == 1 {
			m[name] = vals[0]
		} else if len(vals) > 1 {
			m[name] = vals
		}
	}
	if spec != nil && spec.Operation != nil && spec.Operation.HTTP != nil && len(spec.Operation.HTTP.Params) > 0 {
		for _, pb := range spec.Operation.HTTP.Params {
			if pb.Source == contract.ParamPath {
				continue
			}
			vals := extractParamValues(pb.Source, pb.Name, pathParams, head)
			if len(vals) == 0 && pb.Required {
				return errors.Newf(errors.CodeInvalidArgument, "missing required %s parameter %q", pb.Source.String(), pb.Name).
					WithRemediation("Provide the required " + pb.Source.String() + " parameter " + pb.Name + ".")
			}
			if len(vals) > 0 {
				setVals(pb.Name, vals)
			}
		}
		for _, pb := range spec.Operation.HTTP.Params {
			if pb.Source != contract.ParamPath {
				continue
			}
			vals := extractParamValues(contract.ParamPath, pb.Name, pathParams, head)
			if len(vals) == 0 && pb.Required {
				return errors.Newf(errors.CodeInvalidArgument, "missing required %s parameter %q", pb.Source.String(), pb.Name).
					WithRemediation("Provide the required " + pb.Source.String() + " parameter " + pb.Name + ".")
			}
			if len(vals) > 0 {
				setVals(pb.Name, vals)
			}
		}
		return nil
	}
	// No explicit Params list: bind only route template path parameters (path wins over body).
	for k, v := range pathParams {
		m[k] = v
	}
	return nil
}

func extractParamValues(src contract.ParamSource, name string, pathParams map[string]string, head transport.StreamHead) []string {
	switch src {
	case contract.ParamPath:
		if v, ok := pathParams[name]; ok {
			return []string{v}
		}
	case contract.ParamQuery:
		return head.Query[name]
	case contract.ParamHeader:
		return head.Headers.Values(name)
	case contract.ParamCookie:
		return cookieValues(head.Headers.Values("cookie"), name)
	}
	return nil
}

func cookieValues(cookieHeaders []string, name string) []string {
	if len(cookieHeaders) == 0 {
		return nil
	}
	hdr := make(http.Header, 1)
	for _, h := range cookieHeaders {
		hdr.Add("Cookie", h)
	}
	req := http.Request{Header: hdr}
	var out []string
	for _, c := range req.Cookies() {
		if c.Name == name {
			out = append(out, c.Value)
		}
	}
	return out
}

func lookupParamField(fields map[string]any, pb contract.ParamBinding) (string, any, bool) {
	if pb.Name != "" {
		if v, ok := fields[pb.Name]; ok {
			return pb.Name, v, true
		}
	}
	if pb.Field != "" {
		if v, ok := fields[pb.Field]; ok {
			return pb.Field, v, true
		}
		snake := toSnakeCase(pb.Field)
		if v, ok := fields[snake]; ok {
			return snake, v, true
		}
		normField := strings.ReplaceAll(pb.Field, "_", "")
		for k, v := range fields {
			if strings.EqualFold(strings.ReplaceAll(k, "_", ""), normField) {
				return k, v, true
			}
		}
	}
	return "", nil, false
}

func toSnakeCase(s string) string {
	runes := []rune(s)
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i, r := range runes {
		if unicode.IsUpper(r) {
			if i > 0 {
				prev := runes[i-1]
				nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
				if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
					b.WriteByte('_')
				}
			}
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func validatePathParamValue(name, val string) error {
	if val == "" {
		return errors.Newf(errors.CodeInvalidArgument, "path parameter %q must not be empty", name).
			WithDomain(errors.DomainProtocol)
	}
	if val == "." || val == ".." {
		return errors.Newf(errors.CodeInvalidArgument, "path parameter %q must not be %q", name, val).
			WithDomain(errors.DomainProtocol)
	}
	if strings.Contains(val, "/") {
		return errors.Newf(errors.CodeInvalidArgument, "path parameter %q must not contain '/'", name).
			WithDomain(errors.DomainProtocol)
	}
	if strings.Contains(strings.ToLower(val), "%2f") {
		return errors.Newf(errors.CodeInvalidArgument, "path parameter %q must not contain encoded slash", name).
			WithDomain(errors.DomainProtocol)
	}
	return nil
}

func validateExpandedPath(path string) error {
	for _, seg := range strings.Split(path, "/") {
		if len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}' {
			return errors.Newf(errors.CodeInvalidArgument, "unexpanded path template segment %q in %q", seg, path).
				WithDomain(errors.DomainProtocol)
		}
	}
	return nil
}

func replacePathParam(tmpl, name, val string) (string, error) {
	if err := validatePathParamValue(name, val); err != nil {
		return "", err
	}
	placeholder := "{" + name + "}"
	segs := strings.Split(tmpl, "/")
	for i, seg := range segs {
		if seg == placeholder {
			segs[i] = url.PathEscape(val)
		}
	}
	return strings.Join(segs, "/"), nil
}

func expandPathTemplate(tmpl string, fields map[string]any) (string, []string, error) {
	var used []string
	segs := strings.Split(tmpl, "/")
	for i, seg := range segs {
		if len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}' {
			key := seg[1 : len(seg)-1]
			if val, ok := fields[key]; ok && val != nil {
				sv := stringifyParam(val)
				if err := validatePathParamValue(key, sv); err != nil {
					return "", nil, err
				}
				segs[i] = url.PathEscape(sv)
				used = append(used, key)
			} else {
				return "", nil, errors.Newf(errors.CodeInvalidArgument, "missing path parameter %q for template %q", key, tmpl).
					WithDomain(errors.DomainProtocol)
			}
		}
	}
	return strings.Join(segs, "/"), used, nil
}

func stringifyParamValues(v any) []string {
	switch s := v.(type) {
	case []any:
		out := make([]string, 0, len(s))
		for _, elem := range s {
			if elem != nil {
				out = append(out, stringifyParam(elem))
			}
		}
		return out
	case []string:
		return slices.Clone(s)
	default:
		return []string{stringifyParam(v)}
	}
}

func stringifyParam(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case json.Number:
		return val.String()
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(val)
	default:
		b, _ := json.Marshal(val)
		return strings.Trim(string(b), `"`)
	}
}

func splitFullMethod(path string) (string, string) {
	trimmed := strings.Trim(path, "/")
	idx := strings.LastIndex(trimmed, "/")
	if idx <= 0 || idx >= len(trimmed)-1 {
		return "", ""
	}
	return trimmed[:idx], trimmed[idx+1:]
}

func patternFromContract(p contract.Pattern) message.Pattern {
	switch p {
	case contract.PatternOneWay:
		return message.PatternOneWay
	case contract.PatternServerStream:
		return message.PatternServerStream
	case contract.PatternClientStream:
		return message.PatternClientStream
	case contract.PatternBidiStream:
		return message.PatternBidiStream
	default:
		return message.PatternUnary
	}
}
