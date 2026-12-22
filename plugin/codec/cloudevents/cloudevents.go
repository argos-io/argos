// Package cloudevents implements Argos Stack 6: CloudEvents v1.0 EnvelopeCodec
// over PacketStream transports (MemBus, NATS, Kafka) preserving Delivery Ack/Nack/DLQ
// and supporting asynchronous MQ Request-Reply via protocol.Correlator.
package cloudevents

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

const (
	HeaderID            = "ce-id"
	HeaderSource        = "ce-source"
	HeaderSpecVersion   = "ce-specversion"
	HeaderType          = "ce-type"
	HeaderDataSchema    = "ce-dataschema"
	HeaderSubject       = "ce-subject"
	HeaderTime          = "ce-time"
	HeaderReplyTo       = "ce-replyto"
	HeaderCorrelationID = "ce-correlationid"
)

// Event represents a structured CloudEvents v1.0 JSON envelope.
type Event struct {
	SpecVersion     string          `json:"specversion"`
	ID              string          `json:"id"`
	Source          string          `json:"source"`
	Type            string          `json:"type"`
	DataContentType string          `json:"datacontenttype,omitempty"`
	DataSchema      string          `json:"dataschema,omitempty"`
	Subject         string          `json:"subject,omitempty"`
	Time            string          `json:"time,omitempty"`
	TraceParent     string          `json:"traceparent,omitempty"`
	ReplyTo         string          `json:"replyto,omitempty"`
	CorrelationID   string          `json:"correlationid,omitempty"`
	Data            json.RawMessage `json:"data,omitempty"`
	DataBase64      []byte          `json:"data_base64,omitempty"`
	Extensions      map[string]any  `json:"-"`
}

func isStandardCEAttr(k string) bool {
	switch k {
	case "specversion", "id", "source", "type", "datacontenttype",
		"dataschema", "subject", "time", "traceparent", "replyto",
		"correlationid", "data", "data_base64":
		return true
	}
	return false
}

// MarshalJSON serializes Event including any CloudEvents extension attributes.
func (e Event) MarshalJSON() ([]byte, error) {
	type eventAlias Event
	base, err := json.Marshal(eventAlias(e))
	if err != nil || len(e.Extensions) == 0 {
		return base, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(base, &m); err != nil {
		return nil, err
	}
	for k, v := range e.Extensions {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || isStandardCEAttr(lk) {
			continue
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		m[lk] = raw
	}
	return json.Marshal(m)
}

// UnmarshalJSON deserializes Event while preserving unknown attributes in Extensions.
func (e *Event) UnmarshalJSON(data []byte) error {
	type eventAlias Event
	var alias eventAlias
	if err := json.Unmarshal(data, &alias); err != nil {
		return err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	var exts map[string]any
	for k, raw := range m {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || isStandardCEAttr(lk) {
			continue
		}
		var v any
		if err := json.Unmarshal(raw, &v); err == nil && v != nil {
			if exts == nil {
				exts = make(map[string]any)
			}
			exts[lk] = v
		}
	}
	alias.Extensions = exts
	*e = Event(alias)
	return nil
}

// Protocol implements protocol.Protocol for CloudEvents over PacketStream transports.
type Protocol struct {
	source string
	reg    *codec.Registry
}

// NewProtocol creates a CloudEvents Protocol emitting events from source.
func NewProtocol(source string, reg *codec.Registry) *Protocol {
	if source == "" {
		source = "urn:argos:service"
	}
	if reg == nil {
		reg = codec.NewRegistry()
		js := jsoncodec.Serializer{}
		reg.DefaultSerializer = js
		reg.RegisterSerializer(js)
	}
	return &Protocol{source: source, reg: reg}
}

func (p *Protocol) Name() string { return "cloudevents" }

func (p *Protocol) Match(head transport.StreamHead) bool {
	return head.Scheme == "membus" || head.Scheme == "nats" || head.Scheme == "kafka" ||
		strings.Contains(strings.ToLower(head.Headers.Get("content-type")), "cloudevents") ||
		head.Headers.Get(HeaderSpecVersion) != ""
}

func (p *Protocol) NewFramer() transport.Framer             { return nil } // Native PacketStream
func (p *Protocol) Codec() codec.EnvelopeCodec              { return &ceCodec{proto: p} }
func (p *Protocol) CodecRegistry() *codec.Registry          { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker         { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

type ceCodec struct {
	proto *Protocol
}

func (c *ceCodec) Name() string { return "cloudevents" }

// registry returns reg, falling back to the protocol registry and finally a
// JSON-only registry so a nil registry never panics.
func (c *ceCodec) registry(reg *codec.Registry) *codec.Registry {
	if reg == nil && c.proto != nil {
		reg = c.proto.reg
	}
	if reg == nil {
		reg = codec.NewRegistry()
	}
	if reg.DefaultSerializer == nil {
		cp := *reg
		cp.DefaultSerializer = jsoncodec.Serializer{}
		reg = &cp
	}
	return reg
}

func (c *ceCodec) source() string {
	if c.proto == nil || c.proto.source == "" {
		return "urn:argos:service"
	}
	return c.proto.source
}

func normalizeMediaType(ct string) string {
	base, _, _ := strings.Cut(ct, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

func isStructuredContentType(ct string) bool {
	mt := normalizeMediaType(ct)
	return mt == "application/cloudevents+json" || strings.HasPrefix(mt, "application/cloudevents+")
}

func isJSONMediaType(ct string) bool {
	mt := normalizeMediaType(ct)
	return mt == "" || mt == "application/json" || mt == "text/json" || strings.HasSuffix(mt, "+json")
}

func hasBinaryModeHeaders(hdrs message.Metadata) bool {
	return hdrs.Get(HeaderSpecVersion) != "" ||
		hdrs.Get(HeaderID) != "" ||
		hdrs.Get(HeaderSource) != "" ||
		hdrs.Get(HeaderType) != ""
}

func validateCloudEvent(ev Event) error {
	if strings.TrimSpace(ev.SpecVersion) != "1.0" {
		return errors.Newf(errors.CodeInvalidArgument, "invalid CloudEvents specversion %q (want \"1.0\")", ev.SpecVersion).
			WithDomain(errors.DomainProtocol)
	}
	if strings.TrimSpace(ev.ID) == "" {
		return errors.New(errors.CodeInvalidArgument, "missing required CloudEvents id").
			WithDomain(errors.DomainProtocol)
	}
	if strings.TrimSpace(ev.Source) == "" {
		return errors.New(errors.CodeInvalidArgument, "missing required CloudEvents source").
			WithDomain(errors.DomainProtocol)
	}
	if strings.TrimSpace(ev.Type) == "" {
		return errors.New(errors.CodeInvalidArgument, "missing required CloudEvents type").
			WithDomain(errors.DomainProtocol)
	}
	return nil
}

func (c *ceCodec) DecodeRequest(_ context.Context, ps transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if pkt == nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "nil CloudEvent packet").WithDomain(errors.DomainProtocol)
	}
	reg = c.registry(reg)

	hdrs := message.EnsureMetadata(pkt.Headers.Clone())
	if ps != nil {
		for k, vals := range ps.Head().Headers {
			if _, exists := hdrs[k]; !exists {
				hdrs[k] = slices.Clone(vals)
			}
		}
	}

	ct := hdrs.Get("content-type")
	var (
		ev      Event
		rawData []byte
	)
	if !isStructuredContentType(ct) && hasBinaryModeHeaders(hdrs) {
		// CloudEvents v1.0 Binary Content Mode: attributes in ce-* headers,
		// raw event data directly in pkt.Payload, media type in content-type.
		cid := hdrs.Get(HeaderCorrelationID)
		if cid == "" {
			cid = hdrs.Get(peer.HeaderCorrelationID)
		}
		ev = Event{
			SpecVersion:     hdrs.Get(HeaderSpecVersion),
			ID:              hdrs.Get(HeaderID),
			Source:          hdrs.Get(HeaderSource),
			Type:            hdrs.Get(HeaderType),
			DataContentType: ct,
			DataSchema:      hdrs.Get(HeaderDataSchema),
			Subject:         hdrs.Get(HeaderSubject),
			Time:            hdrs.Get(HeaderTime),
			TraceParent:     hdrs.Get(message.MetaTraceParent),
			ReplyTo:         hdrs.Get(HeaderReplyTo),
			CorrelationID:   cid,
		}
		if ev.TraceParent == "" {
			ev.TraceParent = hdrs.Get("ce-traceparent")
		}
		rawData = slices.Clone(pkt.Payload)
	} else {
		// CloudEvents v1.0 Structured Content Mode (application/cloudevents+json).
		if len(pkt.Payload) == 0 {
			return nil, nil, errors.New(errors.CodeInvalidArgument, "empty structured CloudEvent payload").
				WithDomain(errors.DomainProtocol)
		}
		if err := json.Unmarshal(pkt.Payload, &ev); err != nil {
			return nil, nil, errors.Wrap(errors.CodeInvalidArgument, "invalid CloudEvent JSON", err).
				WithDomain(errors.DomainProtocol)
		}
		trimmedData := bytes.TrimSpace(ev.Data)
		hasData := len(trimmedData) > 0 && string(trimmedData) != "null"
		if hasData && len(ev.DataBase64) > 0 {
			return nil, nil, errors.New(errors.CodeInvalidArgument, "CloudEvent cannot contain both data and data_base64").
				WithDomain(errors.DomainProtocol)
		}
		if len(ev.DataBase64) > 0 {
			rawData = slices.Clone(ev.DataBase64)
		} else if hasData {
			rawData = slices.Clone(trimmedData)
		}
	}

	if err := validateCloudEvent(ev); err != nil {
		return nil, nil, err
	}

	svc, meth := splitEventType(ev.Type)
	if svc == "_mcp" || strings.HasPrefix(svc, "_mcp/") {
		return nil, nil, errors.New(errors.CodeUnimplemented, "internal MCP service is not accessible over CloudEvents").
			WithDomain(errors.DomainProtocol)
	}
	var spec *contract.OperationSpec
	if lookup != nil && svc != "" && meth != "" {
		spec, _ = lookup.LookupOperation(svc, meth)
	}

	ser := reg.DefaultSerializer
	if ev.DataContentType != "" {
		if s, ok := reg.ResolveSerializer(ev.DataContentType); ok {
			ser = s
		}
	}

	var body any
	if spec != nil && spec.NewRequest != nil {
		target := spec.NewRequest()
		if len(rawData) > 0 {
			if err := ser.Unmarshal(rawData, target); err != nil {
				return nil, spec, err
			}
		}
		body = target
	} else if len(rawData) > 0 {
		var m map[string]any
		if err := ser.Unmarshal(rawData, &m); err == nil {
			body = m
		} else {
			body = rawData
		}
	}

	meta := hdrs.Clone()
	if meta == nil {
		meta = make(message.Metadata)
	}
	if ev.TraceParent != "" {
		meta.Set(message.MetaTraceParent, ev.TraceParent)
	}
	meta.Set(HeaderSpecVersion, ev.SpecVersion)
	meta.Set(HeaderID, ev.ID)
	meta.Set(HeaderSource, ev.Source)
	meta.Set(HeaderType, ev.Type)
	if ev.DataContentType != "" {
		meta.Set("ce-datacontenttype", ev.DataContentType)
	}
	if ev.DataSchema != "" {
		meta.Set(HeaderDataSchema, ev.DataSchema)
	}
	if ev.Subject != "" {
		meta.Set(HeaderSubject, ev.Subject)
	}
	if ev.Time != "" {
		meta.Set(HeaderTime, ev.Time)
	}
	if ev.ReplyTo != "" {
		meta.Set(HeaderReplyTo, ev.ReplyTo)
	}
	if ev.CorrelationID != "" {
		meta.Set(HeaderCorrelationID, ev.CorrelationID)
		if meta.Get(peer.HeaderCorrelationID) == "" {
			meta.Set(peer.HeaderCorrelationID, ev.CorrelationID)
		}
	}
	for k, v := range ev.Extensions {
		if v == nil {
			continue
		}
		var str string
		if s, ok := v.(string); ok {
			str = s
		} else if b, err := json.Marshal(v); err == nil {
			str = string(b)
		} else {
			str = fmt.Sprint(v)
		}
		meta.Set("ce-"+k, str)
	}

	pat := message.PatternOneWay
	if spec != nil && spec.Operation != nil && spec.Operation.Pattern == contract.PatternUnary {
		pat = message.PatternUnary
	}
	return &message.Envelope{
		Service:  svc,
		Method:   meth,
		Pattern:  pat,
		Meta:     meta,
		Body:     body,
		Raw:      rawData,
		Delivery: pkt.Delivery,
	}, spec, nil
}

func restoreReplyMeta(dst, reqMeta message.Metadata) {
	if len(reqMeta) == 0 {
		return
	}
	if dst.Get(HeaderReplyTo) == "" {
		if v := reqMeta.Get(HeaderReplyTo); v != "" {
			dst.Set(HeaderReplyTo, v)
		}
	}
	if dst.Get(HeaderCorrelationID) == "" {
		if v := reqMeta.Get(HeaderCorrelationID); v != "" {
			dst.Set(HeaderCorrelationID, v)
		}
	}
	if dst.Get(peer.HeaderCorrelationID) == "" {
		if v := reqMeta.Get(peer.HeaderCorrelationID); v != "" {
			dst.Set(peer.HeaderCorrelationID, v)
		}
	}
}

func (c *ceCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	reqMeta, _ := codec.RequestMetaFromContext(ctx)
	outMeta := envMetaOrEmpty(env).Clone()
	if outMeta == nil {
		outMeta = make(message.Metadata)
	}
	restoreReplyMeta(outMeta, reqMeta)
	// Always emit a fresh server-generated ce-id and configured source instead
	// of echoing client identifiers back.
	outMeta.Del(HeaderID)
	outMeta.Del(HeaderSource)

	if respErr != nil {
		ae := errors.From(respErr)
		errReg := codec.NewRegistry()
		js := jsoncodec.Serializer{}
		errReg.DefaultSerializer = js
		errReg.RegisterSerializer(js)
		body := map[string]any{
			"code":        ae.Code.String(),
			"message":     ae.Message,
			"retryable":   ae.Retryable,
			"remediation": ae.Remediation,
		}
		if len(ae.Details) > 0 {
			body["details"] = ae.Details
		}
		errEnv := &message.Envelope{
			Service: "argos.error",
			Method:  ae.Code.String(),
			Meta:    outMeta,
			Body:    body,
		}
		return c.EncodeRequest(ctx, errEnv, nil, errReg)
	}
	var outEnv message.Envelope
	if env != nil {
		outEnv = *env
	}
	outEnv.Meta = outMeta
	return c.EncodeRequest(ctx, &outEnv, spec, reg)
}

func (c *ceCodec) EncodeRequest(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if env == nil {
		env = &message.Envelope{}
	}
	ser := c.registry(reg).DefaultSerializer
	var (
		data       json.RawMessage
		dataBase64 []byte
	)
	if env.Body != nil {
		b, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		if isJSONMediaType(ser.ContentType()) && json.Valid(b) {
			data = b
		} else {
			dataBase64 = b
		}
	} else if len(env.Raw) > 0 {
		if isJSONMediaType(ser.ContentType()) && json.Valid(env.Raw) {
			data = slices.Clone(env.Raw)
		} else {
			dataBase64 = slices.Clone(env.Raw)
		}
	}

	evType := env.Service + "/" + env.Method
	if evType == "/" && spec != nil && spec.Operation != nil {
		evType = spec.Operation.FullMethod()
	}
	inMeta := envMetaOrEmpty(env)
	if trimmedType := strings.TrimSpace(inMeta.Get(HeaderType)); evType == "/" && trimmedType != "" {
		evType = trimmedType
	}
	id := strings.TrimSpace(inMeta.Get(HeaderID))
	if id == "" {
		// Unguessable, collision-resistant id (CloudEvents requires
		// source+id to be unique; a per-process counter repeats across
		// restarts and instances).
		var err error
		if id, err = newEventID(); err != nil {
			return nil, err
		}
	}
	source := strings.TrimSpace(inMeta.Get(HeaderSource))
	if source == "" {
		source = c.source()
	}
	traceParent := inMeta.Get(message.MetaTraceParent)
	if traceParent == "" {
		traceParent = inMeta.Get("ce-traceparent")
	}
	corrID := inMeta.Get(HeaderCorrelationID)
	if corrID == "" {
		corrID = inMeta.Get(peer.HeaderCorrelationID)
	}
	var exts map[string]any
	for k, vals := range inMeta {
		lk := strings.ToLower(k)
		if !strings.HasPrefix(lk, "ce-") || len(vals) == 0 {
			continue
		}
		attr := strings.TrimPrefix(lk, "ce-")
		if attr == "" || isStandardCEAttr(attr) {
			continue
		}
		if exts == nil {
			exts = make(map[string]any)
		}
		exts[attr] = vals[0]
	}

	ev := Event{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          source,
		Type:            evType,
		DataContentType: ser.ContentType(),
		DataSchema:      inMeta.Get(HeaderDataSchema),
		Subject:         inMeta.Get(HeaderSubject),
		Time:            inMeta.Get(HeaderTime),
		TraceParent:     traceParent,
		ReplyTo:         inMeta.Get(HeaderReplyTo),
		CorrelationID:   corrID,
		Data:            data,
		DataBase64:      dataBase64,
		Extensions:      exts,
	}
	if err := validateCloudEvent(ev); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "failed to marshal CloudEvent", err).WithDomain(errors.DomainProtocol)
	}

	headers := inMeta.Clone()
	headers.Set("content-type", "application/cloudevents+json")
	headers.Set(HeaderSpecVersion, "1.0")
	headers.Set(HeaderID, ev.ID)
	headers.Set(HeaderSource, ev.Source)
	headers.Set(HeaderType, ev.Type)
	if ev.DataSchema != "" {
		headers.Set(HeaderDataSchema, ev.DataSchema)
	}
	if ev.Subject != "" {
		headers.Set(HeaderSubject, ev.Subject)
	}
	if ev.Time != "" {
		headers.Set(HeaderTime, ev.Time)
	}
	if ev.ReplyTo != "" {
		headers.Set(HeaderReplyTo, ev.ReplyTo)
	}
	if ev.CorrelationID != "" {
		headers.Set(HeaderCorrelationID, ev.CorrelationID)
		if headers.Get(peer.HeaderCorrelationID) == "" {
			headers.Set(peer.HeaderCorrelationID, ev.CorrelationID)
		}
	}

	attrs := make(map[string]string)
	if spec != nil && spec.Operation != nil && spec.Operation.MQ != nil && spec.Operation.MQ.Topic != "" {
		attrs["mq.topic"] = spec.Operation.MQ.Topic
	}
	if ev.ReplyTo != "" {
		attrs["mq.reply_to"] = ev.ReplyTo
	}

	return &transport.Packet{
		Headers: headers,
		Attrs:   attrs,
		Payload: payload,
	}, nil
}

func (c *ceCodec) DecodeResponse(ctx context.Context, ps transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	reg = c.registry(reg)
	env, _, err := c.DecodeRequest(ctx, ps, pkt, nil, reg)
	if err != nil {
		return nil, err
	}
	if env.Service == "argos.error" {
		if m, ok := env.Body.(map[string]any); ok {
			code, ok := errors.ParseCode(fmt.Sprint(m["code"]))
			if !ok || code == errors.CodeOK {
				code = errors.CodeUnknown
			}
			msg, _ := m["message"].(string)
			rem, _ := m["remediation"].(string)
			retryable, _ := m["retryable"].(bool)
			ae := errors.New(code, msg).WithRemediation(rem).WithRetryable(retryable)
			if rawDetails, ok := m["details"]; ok && rawDetails != nil {
				if b, mErr := json.Marshal(rawDetails); mErr == nil {
					var dets []errors.Detail
					if uErr := json.Unmarshal(b, &dets); uErr == nil && len(dets) > 0 {
						ae = ae.WithDetails(dets...)
					}
				}
			}
			return nil, ae
		}
	}
	if spec != nil && spec.NewResponse != nil {
		ser := reg.DefaultSerializer
		if dct := env.Meta.Get("ce-datacontenttype"); dct != "" {
			if s, ok := reg.ResolveSerializer(dct); ok {
				ser = s
			}
		}
		target := spec.NewResponse()
		if len(env.Raw) > 0 {
			if err := ser.Unmarshal(env.Raw, target); err != nil {
				return nil, err
			}
		}
		env.Body = target
	}
	return env, nil
}

// RequestReplyClient correlates split-channel MQ requests and replies using protocol.Correlator.
type RequestReplyClient struct {
	proto      *Protocol
	pubStream  transport.PacketStream
	replyTopic string
	corr       *protocol.Correlator[string]
	writeMu    sync.Mutex
	cancel     context.CancelFunc
	done       chan struct{}
	closeOnce  sync.Once
}

// NewRequestReplyClient starts consuming replyStream to resolve asynchronous requests sent on pubStream.
// The reply reader runs until ctx is done or Close is called; replyStream.ReadPacket must honor its ctx.
func NewRequestReplyClient(ctx context.Context, proto *Protocol, pubStream, replyStream transport.PacketStream, replyTopic string) *RequestReplyClient {
	if proto == nil {
		proto = NewProtocol("", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rctx, cancel := context.WithCancel(ctx)
	r := &RequestReplyClient{
		proto:      proto,
		pubStream:  pubStream,
		replyTopic: replyTopic,
		corr:       protocol.NewCorrelator[string](),
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	if replyStream == nil {
		r.corr.Close(errors.New(errors.CodeFailedPrecondition, "cloudevents request-reply client has no reply stream").
			WithDomain(errors.DomainProtocol))
		close(r.done)
		return r
	}
	go func() {
		defer close(r.done)
		for {
			pkt, err := replyStream.ReadPacket(rctx)
			if err != nil {
				r.corr.Close(errors.Wrap(errors.CodeUnavailable, "cloudevents reply stream ended", err).
					WithDomain(errors.DomainProtocol))
				return
			}
			if pkt == nil {
				continue
			}
			var cid string
			ct := pkt.Headers.Get("content-type")
			if (isStructuredContentType(ct) || !hasBinaryModeHeaders(pkt.Headers)) && len(pkt.Payload) > 0 {
				var ev Event
				_ = json.Unmarshal(pkt.Payload, &ev)
				cid = ev.CorrelationID
			}
			if cid == "" {
				cid = pkt.Headers.Get(HeaderCorrelationID)
			}
			if cid == "" {
				cid = pkt.Headers.Get(peer.HeaderCorrelationID)
			}
			if cid != "" {
				if !r.corr.Resolve(cid, pkt) && pkt.Delivery != nil {
					_ = pkt.Delivery.Ack(rctx)
				}
			} else if pkt.Delivery != nil {
				_ = pkt.Delivery.Ack(rctx)
			}
		}
	}()
	return r
}

// Call publishes a CloudEvent request carrying ce-replyto and ce-correlationid and awaits the reply.
func (r *RequestReplyClient) Call(ctx context.Context, env *message.Envelope, spec *contract.OperationSpec) (*message.Envelope, error) {
	if env == nil {
		return nil, errors.New(errors.CodeInvalidArgument, "nil request envelope").WithDomain(errors.DomainProtocol)
	}
	if r.pubStream == nil {
		return nil, errors.New(errors.CodeFailedPrecondition, "cloudevents request-reply client has no publish stream").
			WithDomain(errors.DomainProtocol)
	}
	// Random correlation ids so replies cannot be predicted/spoofed by other
	// publishers on the shared reply topic.
	cid, err := newEventID()
	if err != nil {
		return nil, err
	}
	pending, err := r.corr.Register(cid)
	if err != nil {
		return nil, err
	}

	reqEnv := env.Clone()
	reqEnv.Meta = message.EnsureMetadata(reqEnv.Meta)
	reqEnv.Meta.Set(HeaderReplyTo, r.replyTopic)
	reqEnv.Meta.Set(HeaderCorrelationID, cid)

	pkt, err := r.proto.Codec().EncodeRequest(ctx, reqEnv, spec, r.proto.CodecRegistry())
	if err != nil {
		pending.Cancel()
		return nil, err
	}

	r.writeMu.Lock()
	err = r.pubStream.WritePacket(ctx, pkt)
	r.writeMu.Unlock()
	if err != nil {
		pending.Cancel()
		return nil, err
	}

	respPkt, err := pending.Wait(ctx)
	if err != nil {
		return nil, err
	}
	if respPkt != nil && respPkt.Delivery != nil {
		_ = respPkt.Delivery.Ack(ctx)
	}
	return r.proto.Codec().DecodeResponse(ctx, nil, respPkt, spec, r.proto.CodecRegistry())
}

// Close stops the reply reader goroutine, fails pending calls with
// UNAVAILABLE and waits for the reader to exit. It is idempotent.
func (r *RequestReplyClient) Close() {
	r.closeOnce.Do(func() {
		r.corr.Close(errors.New(errors.CodeUnavailable, "cloudevents request-reply client closed").
			WithDomain(errors.DomainProtocol))
		r.cancel()
	})
	<-r.done
}

// newEventID returns a random RFC 4122 version-4 UUID string.
func newEventID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", errors.Wrap(errors.CodeInternal, "failed to generate CloudEvent id", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:], b[10:16])
	return string(out[:]), nil
}

func splitEventType(t string) (string, string) {
	idx := strings.LastIndex(t, "/")
	if idx <= 0 || idx >= len(t)-1 {
		return "", t
	}
	return t[:idx], t[idx+1:]
}

func envMetaOrEmpty(env *message.Envelope) message.Metadata {
	if env == nil || env.Meta == nil {
		return make(message.Metadata)
	}
	return env.Meta
}
