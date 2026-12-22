package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/binmeta"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

const (
	// SubprotocolPrefix matches Connect RFC 008 WebSocket subprotocols.
	SubprotocolPrefix = "connectrpc.1+"
	// SubprotocolProto selects binary Protobuf frames under Connect WebSocket.
	SubprotocolProto = "connectrpc.1+proto"
	// SubprotocolJSON selects UTF-8 JSON frames under Connect WebSocket.
	SubprotocolJSON = "connectrpc.1+json"

	markerMetadata  = 'M'
	markerBody      = 'B'
	markerClientEnd = 'C'
	markerServerEnd = 'S'

	attrServerMSent = "ws.connect.server_m_sent"
	attrServerMSeen = "ws.connect.server_m_seen"
	attrServerSSeen = "ws.connect.server_s_seen"
	attrBodyCount   = "ws.connect.body_count"

	typeGoogleAPIsPrefix = "type.googleapis.com/"
)

// ConnectOption customizes the Connect WebSocket Streaming Protocol (RFC 008).
type ConnectOption func(*ConnectProtocol)

// WithConnectRegistry sets a custom codec.Registry (for example protocodec.NewRegistry()).
func WithConnectRegistry(reg *codec.Registry) ConnectOption {
	return func(p *ConnectProtocol) {
		if reg != nil {
			p.reg = reg
		}
	}
}

// WithConnectCodecName sets the outbound client subprotocol serializer ("proto" or "json").
func WithConnectCodecName(name string) ConnectOption {
	return func(p *ConnectProtocol) {
		p.codecName = strings.ToLower(strings.TrimSpace(name))
	}
}

// WithHeaderAllowList configures an explicit allowlist of client leading metadata keys accepted
// inside the in-band 'M' frame on the server. When nil, custom non-forbidden headers pass through.
func WithHeaderAllowList(keys ...string) ConnectOption {
	return func(p *ConnectProtocol) {
		m := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			if lk := strings.ToLower(strings.TrimSpace(k)); lk != "" {
				m[lk] = struct{}{}
			}
		}
		p.allowList = m
	}
}

// ConnectProtocol implements RFC 008 Connect WebSocket Streaming natively without third-party RPC dependencies.
type ConnectProtocol struct {
	reg       *codec.Registry
	codecName string
	allowList map[string]struct{}
	codec     connectWSEnvelopeCodec
}

var _ protocol.Protocol = (*ConnectProtocol)(nil)

// NewConnectProtocol constructs a Connect RFC 008 WebSocket Streaming protocol handler.
func NewConnectProtocol(opts ...ConnectOption) *ConnectProtocol {
	reg := codec.NewRegistry()
	js := jsoncodec.Serializer{}
	reg.DefaultSerializer = js
	reg.RegisterSerializer(js)

	p := &ConnectProtocol{reg: reg}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.codec = connectWSEnvelopeCodec{p: p}
	return p
}

func (p *ConnectProtocol) Name() string { return "connect-ws" }

func (p *ConnectProtocol) Match(head transport.StreamHead) bool {
	if head.Scheme != "ws" && head.Scheme != "wss" {
		return false
	}
	return strings.HasPrefix(head.Attrs[AttrSubprotocol], SubprotocolPrefix)
}

func (p *ConnectProtocol) NewFramer() transport.Framer             { return nil }
func (p *ConnectProtocol) Codec() codec.EnvelopeCodec              { return p.codec }
func (p *ConnectProtocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *ConnectProtocol) Handshaker() protocol.Handshaker         { return connectWSHandshaker{p: p} }
func (p *ConnectProtocol) ControlHandler() protocol.ControlHandler { return nil }

func (p *ConnectProtocol) outboundCodecName(reg *codec.Registry) string {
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

type connectWSHandshaker struct {
	p *ConnectProtocol
}

// ServerHandshake is intentionally a no-op so StreamHeadResolver can reject unknown/non-streaming
// procedures or zero/invalid connect-timeout-ms pre-dispatch without blocking on client M.
func (h connectWSHandshaker) ServerHandshake(context.Context, transport.PacketStream) (message.SessionView, error) {
	return nil, nil
}

// ClientHandshake immediately sends the mandatory RFC 008 leading Metadata-Message M[...] without
// waiting for the server's M frame (preventing server-speaks-first deadlocks).
func (h connectWSHandshaker) ClientHandshake(ctx context.Context, ps transport.PacketStream) (message.SessionView, error) {
	entries := metaToMArray(ps.Head().Headers)
	b, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	pkt := &transport.Packet{
		Attrs:   map[string]string{AttrMessageType: MessageTypeText},
		Payload: append([]byte{markerMetadata}, b...),
	}
	return nil, ps.WritePacket(ctx, pkt)
}

type connectWSEnvelopeCodec struct {
	p *ConnectProtocol
}

var (
	_ codec.EnvelopeCodec      = connectWSEnvelopeCodec{}
	_ codec.StreamHeadResolver = connectWSEnvelopeCodec{}
	_ codec.StreamFinalizer    = connectWSEnvelopeCodec{}
	_ codec.StreamEOFHandler   = connectWSEnvelopeCodec{}
	_ codec.StreamHeadPreparer = connectWSEnvelopeCodec{}
)

func (connectWSEnvelopeCodec) Name() string { return "connect-ws" }

func (c connectWSEnvelopeCodec) ResolveStreamHead(ctx context.Context, ps transport.PacketStream, lookup contract.OperationLookup, _ *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	head := ps.Head()
	svc, meth := splitFullMethod(head.Path)
	meta := make(message.Metadata)

	if err := applyWSInboundTimeout(head.Query, meta); err != nil {
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil, err
	}

	var spec *contract.OperationSpec
	if lookup != nil {
		if svc == "" || meth == "" {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "invalid Connect WebSocket path %q", head.Path).
					WithDomain(errors.DomainProtocol)
		}
		var ok bool
		spec, ok = lookup.LookupOperation(svc, meth)
		if !ok {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, nil,
				errors.Newf(errors.CodeUnimplemented, "unknown Connect WebSocket method %s/%s", svc, meth).
					WithDomain(errors.DomainProtocol)
		}
		if spec != nil && spec.Operation != nil &&
			spec.Operation.Pattern != contract.PatternClientStream &&
			spec.Operation.Pattern != contract.PatternBidiStream {
			return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
				errors.Newf(errors.CodeUnimplemented, "Connect WebSocket only permits client/bidi streaming, not %s", spec.Operation.Pattern).
					WithDomain(errors.DomainProtocol)
		}
	}

	// Read mandatory client leading metadata frame M[...].
	pkt, err := ps.ReadPacket(ctx)
	if err != nil {
		_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.Wrap(errors.CodeInternal, "failed reading Connect WebSocket leading M frame", err).
				WithDomain(errors.DomainProtocol)
	}
	if pkt.Attrs[AttrMessageType] != MessageTypeText {
		_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.New(errors.CodeInternal, "Connect WebSocket leading M message must be text frame").
				WithDomain(errors.DomainProtocol)
	}
	if !utf8.Valid(pkt.Payload) {
		_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1007"}})
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.New(errors.CodeInternal, "invalid UTF-8 in Connect WebSocket M message").
				WithDomain(errors.DomainProtocol)
	}
	if len(pkt.Payload) < 2 || pkt.Payload[0] != markerMetadata {
		_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.New(errors.CodeInternal, "expected Connect WebSocket leading M[...] message").
				WithDomain(errors.DomainProtocol)
	}

	var entries [][]string
	if err := json.Unmarshal(pkt.Payload[1:], &entries); err != nil {
		_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return &message.Envelope{Service: svc, Method: meth, Meta: meta}, spec,
			errors.Wrap(errors.CodeInternal, "invalid Connect WebSocket M metadata JSON", err).
				WithDomain(errors.DomainProtocol)
	}
	for _, entry := range entries {
		if len(entry) == 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(entry[0]))
		if k == "" || isForbiddenClientMHeader(k) {
			continue
		}
		if c.p != nil && c.p.allowList != nil {
			if _, ok := c.p.allowList[k]; !ok {
				continue
			}
		}
		if binmeta.IsBinaryKey(k) {
			for _, v := range entry[1:] {
				if raw, decErr := binmeta.DecodeValue(v); decErr == nil {
					meta.Add(k, binmeta.EncodeValue(raw))
				}
			}
		} else if len(entry) > 1 {
			meta.Add(k, entry[1:]...)
		}
	}

	// Server must send leading M[] before dispatching handler or sending B/S.
	if err := ps.WritePacket(ctx, &transport.Packet{
		Attrs:   map[string]string{AttrMessageType: MessageTypeText},
		Payload: []byte("M[]"),
	}); err != nil {
		return nil, spec, err
	}
	// Persist sanitized/allowlisted M[...] metadata onto ps so stream.Meta() and
	// subsequent Recv() envelopes observe the resolved metadata.
	_ = ps.WriteHead(ctx, transport.StreamHead{
		Headers: meta,
		Attrs: map[string]string{
			attrServerMSent:    "true",
			attrReplaceHeaders: "true",
		},
	})

	pat := message.PatternBidiStream
	if spec != nil && spec.Operation != nil {
		pat = pipeline.MessagePattern(spec.Operation.Pattern)
	}
	return &message.Envelope{
		Service: svc,
		Method:  meth,
		Pattern: pat,
		Meta:    meta,
	}, spec, nil
}

func (c connectWSEnvelopeCodec) DecodeRequest(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	head := ps.Head()
	svc, meth := splitFullMethod(head.Path)
	var spec *contract.OperationSpec
	if lookup != nil && svc != "" && meth != "" {
		spec, _ = lookup.LookupOperation(svc, meth)
	}

	if pkt == nil || len(pkt.Payload) == 0 {
		_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return nil, spec, errors.New(errors.CodeInternal, "empty Connect WebSocket frame").
			WithDomain(errors.DomainProtocol)
	}
	if pkt.Attrs[AttrMessageType] == MessageTypeText && !utf8.Valid(pkt.Payload) {
		_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1007"}})
		return nil, spec, errors.New(errors.CodeInternal, "invalid UTF-8 in Connect WebSocket text message").
			WithDomain(errors.DomainProtocol)
	}

	marker := pkt.Payload[0]
	bodyBytes := pkt.Payload[1:]

	switch marker {
	case markerClientEnd:
		if pkt.Attrs[AttrMessageType] != MessageTypeText {
			_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
			return nil, spec, errors.New(errors.CodeInternal, "Connect WebSocket C marker requires text frame").
				WithDomain(errors.DomainProtocol)
		}
		if len(bodyBytes) != 0 {
			_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
			return nil, spec, errors.New(errors.CodeInternal, "Connect WebSocket C marker must carry empty payload").
				WithDomain(errors.DomainProtocol)
		}
		return nil, spec, io.EOF

	case markerBody:
		codecName := subprotoCodecName(head.Attrs[AttrSubprotocol])
		wantFrame := expectedBodyFrameType(codecName)
		if pkt.Attrs[AttrMessageType] != wantFrame {
			_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
			return nil, spec, errors.Newf(errors.CodeInternal, "Connect WebSocket B marker expected %s frame, got %s", wantFrame, pkt.Attrs[AttrMessageType]).
				WithDomain(errors.DomainProtocol)
		}
		ser, err := resolveWSSerializer(codecName, reg)
		if err != nil {
			return nil, spec, err
		}
		var body any
		if spec != nil && spec.NewRequest != nil {
			target := spec.NewRequest()
			if err := ser.Unmarshal(bodyBytes, target); err != nil {
				return nil, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid Connect WebSocket B payload", err).
					WithDomain(errors.DomainProtocol)
			}
			body = target
		} else if len(bodyBytes) > 0 {
			m := make(map[string]any)
			if err := ser.Unmarshal(bodyBytes, &m); err != nil {
				return nil, spec, errors.Wrap(errors.CodeInvalidArgument, "invalid Connect WebSocket B payload", err).
					WithDomain(errors.DomainProtocol)
			}
			body = m
		}
		pat := message.PatternBidiStream
		if spec != nil && spec.Operation != nil {
			pat = pipeline.MessagePattern(spec.Operation.Pattern)
		}
		return &message.Envelope{
			Service: svc,
			Method:  meth,
			Pattern: pat,
			Meta:    head.Headers.Clone(),
			Body:    body,
			Raw:     slices.Clone(bodyBytes),
		}, spec, nil

	default:
		_ = ps.WriteHead(context.Background(), transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1002"}})
		return nil, spec, errors.Newf(errors.CodeInternal, "unexpected Connect WebSocket client marker %q", marker).
			WithDomain(errors.DomainProtocol)
	}
}

func (c connectWSEnvelopeCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	head, _ := transport.StreamHeadFromContext(ctx)
	codecName := subprotoCodecName(head.Attrs[AttrSubprotocol])
	if codecName == "" {
		codecName = c.p.outboundCodecName(reg)
	}

	if respErr != nil {
		endWire := connectEndStreamWire{
			Error: encodeConnectErrorWire(respErr),
		}
		if env != nil && len(env.Meta) > 0 {
			endWire.Metadata = encodeEndStreamMeta(env.Meta)
		}
		b, err := json.Marshal(endWire)
		if err != nil {
			return nil, err
		}
		sPkt := &transport.Packet{
			Attrs:   map[string]string{AttrMessageType: MessageTypeText},
			Payload: append([]byte{markerServerEnd}, b...),
		}
		if head.Attrs[attrServerMSent] != "true" {
			return &transport.Packet{
				Attrs:   map[string]string{AttrMessageType: MessageTypeText},
				Payload: []byte("M[]"),
				Extra:   []*transport.Packet{sPkt},
			}, nil
		}
		return sPkt, nil
	}

	ser, err := resolveWSSerializer(codecName, reg)
	if err != nil {
		return nil, err
	}
	var payload []byte
	if env != nil && env.Body != nil {
		b, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		payload = b
	}
	return &transport.Packet{
		Attrs:   map[string]string{AttrMessageType: expectedBodyFrameType(codecName)},
		Payload: append([]byte{markerBody}, payload...),
	}, nil
}

func (c connectWSEnvelopeCodec) EncodeStreamEnd(_ context.Context, ps transport.PacketStream, _ bool, streamErr error, _ *contract.OperationSpec, _ *codec.Registry) (*transport.Packet, error) {
	var endWire connectEndStreamWire
	if streamErr != nil {
		endWire.Error = encodeConnectErrorWire(streamErr)
	}
	if ps != nil {
		if trl := ps.Trailers(); len(trl) > 0 {
			if encoded := encodeEndStreamMeta(trl); len(encoded) > 0 {
				endWire.Metadata = encoded
			}
		}
	}
	b, err := json.Marshal(endWire)
	if err != nil {
		return nil, err
	}
	sPkt := &transport.Packet{
		Attrs:   map[string]string{AttrMessageType: MessageTypeText},
		Payload: append([]byte{markerServerEnd}, b...),
	}
	if ps != nil && ps.Head().Attrs[attrServerMSent] != "true" {
		return &transport.Packet{
			Attrs:   map[string]string{AttrMessageType: MessageTypeText},
			Payload: []byte("M[]"),
			Extra:   []*transport.Packet{sPkt},
		}, nil
	}
	return sPkt, nil
}

func (c connectWSEnvelopeCodec) PrepareStreamHead(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry, head *transport.StreamHead) error {
	if head == nil {
		return nil
	}
	if head.Scheme == "" || head.Scheme == "http" {
		head.Scheme = "ws"
	} else if head.Scheme == "https" {
		head.Scheme = "wss"
	}
	head.Method = "GET"
	if spec != nil && spec.Operation != nil {
		head.Path = "/" + spec.Operation.FullMethod()
	} else if env != nil && env.Service != "" && env.Method != "" {
		head.Path = "/" + env.Service + "/" + env.Method
	}
	if head.Attrs == nil {
		head.Attrs = make(map[string]string)
	}
	codecName := c.p.outboundCodecName(reg)
	if head.Attrs[AttrSubprotocol] == "" {
		head.Attrs[AttrSubprotocol] = SubprotocolPrefix + codecName
	}
	head.Attrs[AttrCloseWriteText] = string(markerClientEnd)

	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			ms := max(int64(0), time.Until(dl).Milliseconds())
			if head.Query == nil {
				head.Query = make(map[string][]string)
			}
			head.Query["connect-timeout-ms"] = []string{strconv.FormatInt(ms, 10)}
		}
	}
	if env != nil {
		if raw := env.Meta.Get(message.MetaDeadline); raw != "" {
			if head.Query == nil {
				head.Query = make(map[string][]string)
			}
			if _, exists := head.Query["connect-timeout-ms"]; !exists {
				head.Query["connect-timeout-ms"] = []string{raw}
			}
		}
	}
	return nil
}

func (c connectWSEnvelopeCodec) EncodeRequest(ctx context.Context, env *message.Envelope, _ *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	var codecName string
	if head, ok := transport.StreamHeadFromContext(ctx); ok {
		codecName = subprotoCodecName(head.Attrs[AttrSubprotocol])
	}
	if codecName == "" {
		codecName = c.p.outboundCodecName(reg)
	}
	ser, err := resolveWSSerializer(codecName, reg)
	if err != nil {
		return nil, err
	}
	var payload []byte
	if env != nil && env.Body != nil {
		b, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		payload = b
	}
	return &transport.Packet{
		Attrs:   map[string]string{AttrMessageType: expectedBodyFrameType(codecName)},
		Payload: append([]byte{markerBody}, payload...),
	}, nil
}

func (c connectWSEnvelopeCodec) DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	head := ps.Head()
	codecName := subprotoCodecName(head.Attrs[AttrSubprotocol])
	if codecName == "" {
		codecName = c.p.outboundCodecName(reg)
	}

	cur := pkt
	for cur != nil {
		if len(cur.Payload) == 0 {
			_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
			_ = ps.Close()
			return nil, errors.New(errors.CodeInternal, "empty Connect WebSocket server message").
				WithDomain(errors.DomainProtocol)
		}
		if cur.Attrs[AttrMessageType] == MessageTypeText && !utf8.Valid(cur.Payload) {
			_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "1007"}})
			_ = ps.Close()
			return nil, errors.New(errors.CodeInternal, "invalid UTF-8 in Connect WebSocket server text message").
				WithDomain(errors.DomainProtocol)
		}

		marker := cur.Payload[0]
		bodyBytes := cur.Payload[1:]

		switch marker {
		case markerMetadata:
			curHead := ps.Head()
			if curHead.Attrs[attrServerMSeen] == "true" || curHead.Attrs[attrBodyCount] != "" {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeDataLoss, "duplicate or post-body Connect WebSocket server M frame").
					WithDomain(errors.DomainProtocol)
			}
			if cur.Attrs[AttrMessageType] != MessageTypeText {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeDataLoss, "Connect WebSocket server M marker requires text frame").
					WithDomain(errors.DomainProtocol)
			}
			var entries [][]string
			if err := json.Unmarshal(bodyBytes, &entries); err != nil {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.Wrap(errors.CodeDataLoss, "invalid Connect WebSocket server M JSON", err).
					WithDomain(errors.DomainProtocol)
			}
			srvMeta := make(message.Metadata)
			for _, entry := range entries {
				if len(entry) >= 2 {
					srvMeta.Add(strings.ToLower(entry[0]), entry[1:]...)
				}
			}
			_ = ps.WriteHead(ctx, transport.StreamHead{
				Headers: srvMeta,
				Attrs: map[string]string{
					attrServerMSeen:    "true",
					attrReplaceHeaders: "true",
				},
			})
			nextPkt, err := ps.ReadPacket(ctx)
			if err != nil {
				return nil, err
			}
			cur = nextPkt

		case markerBody:
			if ps.Head().Attrs[attrServerMSeen] != "true" {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeDataLoss, "Connect WebSocket server B frame received before leading M frame").
					WithDomain(errors.DomainProtocol)
			}
			wantFrame := expectedBodyFrameType(codecName)
			if cur.Attrs[AttrMessageType] != wantFrame {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.Newf(errors.CodeInternal, "Connect WebSocket server B expected %s frame, got %s", wantFrame, cur.Attrs[AttrMessageType]).
					WithDomain(errors.DomainProtocol)
			}
			count := 0
			if cStr := ps.Head().Attrs[attrBodyCount]; cStr != "" {
				count, _ = strconv.Atoi(cStr)
			}
			count++
			if spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternClientStream && count > 1 {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeUnimplemented, "ClientStream received multiple B response frames").
					WithDomain(errors.DomainProtocol)
			}
			_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{attrBodyCount: strconv.Itoa(count)}})

			ser, err := resolveWSSerializer(codecName, reg)
			if err != nil {
				return nil, err
			}
			var body any
			if spec != nil && spec.NewResponse != nil {
				target := spec.NewResponse()
				if err := ser.Unmarshal(bodyBytes, target); err != nil {
					return nil, errors.Wrap(errors.CodeInternal, "failed decoding Connect WebSocket B response", err).
						WithDomain(errors.DomainProtocol)
				}
				body = target
			} else if len(bodyBytes) > 0 {
				m := make(map[string]any)
				if err := ser.Unmarshal(bodyBytes, &m); err != nil {
					return nil, errors.Wrap(errors.CodeInternal, "failed decoding Connect WebSocket B response", err).
						WithDomain(errors.DomainProtocol)
				}
				body = m
			}
			var svc, meth string
			var pat message.Pattern = message.PatternBidiStream
			if spec != nil && spec.Operation != nil {
				svc = spec.Operation.Service
				meth = spec.Operation.Name
				pat = pipeline.MessagePattern(spec.Operation.Pattern)
			}
			return &message.Envelope{
				Service: svc,
				Method:  meth,
				Pattern: pat,
				Meta:    ps.Head().Headers,
				Body:    body,
				Raw:     slices.Clone(bodyBytes),
			}, nil

		case markerServerEnd:
			if ps.Head().Attrs[attrServerMSeen] != "true" {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeDataLoss, "Connect WebSocket server S frame received before leading M frame").
					WithDomain(errors.DomainProtocol)
			}
			if cur.Attrs[AttrMessageType] != MessageTypeText {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.New(errors.CodeInternal, "Connect WebSocket S marker requires text frame").
					WithDomain(errors.DomainProtocol)
			}
			var wire connectEndStreamWire
			if err := json.Unmarshal(bodyBytes, &wire); err != nil {
				_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
				_ = ps.Close()
				return nil, errors.Wrap(errors.CodeInternal, "invalid Connect WebSocket EndStreamResponse JSON", err).
					WithDomain(errors.DomainProtocol)
			}
			if len(wire.Metadata) > 0 {
				trl := make(message.Metadata, len(wire.Metadata))
				for k, vals := range wire.Metadata {
					lk := strings.ToLower(strings.TrimSpace(k))
					if lk == "" {
						continue
					}
					trl.Add(lk, vals...)
				}
				if len(trl) > 0 {
					_ = ps.WriteTrailers(trl)
				}
			}
			_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{attrServerSSeen: "true"}})
			_ = ps.Close()
			if wire.Error != nil {
				return nil, decodeConnectErrorWire(wire.Error, 200)
			}
			if spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternClientStream {
				bodyCount, _ := strconv.Atoi(ps.Head().Attrs[attrBodyCount])
				if bodyCount == 0 {
					return nil, errors.New(errors.CodeUnimplemented, "ClientStream received EndStreamResponse without B response message").
						WithDomain(errors.DomainProtocol)
				}
			}
			return nil, io.EOF

		default:
			_ = ps.WriteHead(ctx, transport.StreamHead{Attrs: map[string]string{AttrCloseCode: "3102"}})
			_ = ps.Close()
			return nil, errors.Newf(errors.CodeInternal, "unexpected Connect WebSocket server marker %q", marker).
				WithDomain(errors.DomainProtocol)
		}
	}
	return nil, io.EOF
}

func (c connectWSEnvelopeCodec) HandleEOF(_ context.Context, ps transport.PacketStream, _ *contract.OperationSpec, _ *codec.Registry) (*message.Envelope, error) {
	if ps != nil && ps.Head().Attrs[attrServerSSeen] != "true" {
		return nil, errors.New(errors.CodeInternal, "Connect WebSocket closed without Server-End-Stream message").
			WithDomain(errors.DomainProtocol)
	}
	return nil, nil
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

func encodeConnectErrorWire(err error) *connectErrorWire {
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

func decodeConnectErrorWire(wire *connectErrorWire, httpStatus int) error {
	if wire == nil {
		return errors.Newf(connectHTTPStatusToCode(httpStatus), "Connect HTTP error %d", httpStatus).
			WithDomain(errors.DomainProtocol)
	}
	code, ok := errors.ParseCode(wire.Code)
	if !ok || code == errors.CodeOK {
		code = connectHTTPStatusToCode(httpStatus)
		if code == errors.CodeOK {
			code = errors.CodeUnknown
		}
	}
	ae := errors.New(code, wire.Message).WithDomain(errors.DomainBusiness)
	if code == errors.CodeUnavailable && (httpStatus == 502 || httpStatus == 503 || httpStatus == 504) {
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

func connectHTTPStatusToCode(status int) errors.Code {
	switch status {
	case 400:
		return errors.CodeInternal
	case 401:
		return errors.CodeUnauthenticated
	case 403:
		return errors.CodePermissionDenied
	case 404, 405:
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

func applyWSInboundTimeout(q map[string][]string, target message.Metadata) error {
	vals := q["connect-timeout-ms"]
	if len(vals) == 0 || vals[0] == "" {
		return nil
	}
	raw := vals[0]
	if len(raw) > 10 {
		return errors.Newf(errors.CodeInvalidArgument, "invalid connect-timeout-ms %q", raw).
			WithDomain(errors.DomainProtocol)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return errors.Newf(errors.CodeInvalidArgument, "invalid connect-timeout-ms %q", raw).
				WithDomain(errors.DomainProtocol)
		}
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "invalid connect-timeout-ms", err).
			WithDomain(errors.DomainProtocol)
	}
	if ms == 0 {
		return errors.New(errors.CodeDeadlineExceeded, "Connect WebSocket connect-timeout-ms=0").
			WithDomain(errors.DomainProtocol)
	}
	target.Set(message.MetaDeadline, strconv.FormatInt(ms, 10))
	return nil
}

func metaToMArray(hdrs message.Metadata) [][]string {
	if len(hdrs) == 0 {
		return [][]string{}
	}
	keys := make([]string, 0, len(hdrs))
	for k := range hdrs {
		lk := strings.ToLower(k)
		if lk == "host" || lk == "upgrade" || lk == "connection" ||
			strings.HasPrefix(lk, "sec-websocket-") || strings.HasPrefix(lk, "connect-") ||
			strings.HasPrefix(lk, "x-argos-") || strings.HasPrefix(lk, ":") {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([][]string, 0, len(keys))
	for _, k := range keys {
		row := append([]string{strings.ToLower(k)}, hdrs[k]...)
		out = append(out, row)
	}
	return out
}

func encodeEndStreamMeta(md message.Metadata) map[string][]string {
	out := make(map[string][]string)
	for k, vals := range md {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "connect-") || strings.HasPrefix(lk, "x-argos-") || strings.HasPrefix(lk, ":") {
			continue
		}
		out[lk] = slices.Clone(vals)
	}
	return out
}

func isForbiddenClientMHeader(k string) bool {
	if strings.HasPrefix(k, "sec-") || strings.HasPrefix(k, "proxy-") || strings.HasPrefix(k, "connect-") || strings.HasPrefix(k, ":") {
		return true
	}
	switch k {
	case "host", "origin", "cookie", "referer", "user-agent", "connection", "upgrade", "content-length":
		return true
	}
	return false
}

func subprotoCodecName(sp string) string {
	if !strings.HasPrefix(sp, SubprotocolPrefix) {
		return ""
	}
	return strings.TrimPrefix(sp, SubprotocolPrefix)
}

func expectedBodyFrameType(codecName string) string {
	if codecName == "proto" {
		return MessageTypeBinary
	}
	return MessageTypeText
}

func resolveWSSerializer(name string, reg *codec.Registry) (codec.Serializer, error) {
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
	return nil, errors.Newf(errors.CodeUnimplemented, "unsupported Connect WebSocket serializer %q", name).
		WithDomain(errors.DomainProtocol)
}

func splitFullMethod(path string) (string, string) {
	trimmed := strings.TrimPrefix(path, "/")
	svc, meth, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "", ""
	}
	return svc, meth
}
