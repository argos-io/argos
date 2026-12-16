// Package cloudevents implements Argos Stack 6: CloudEvents v1.0 EnvelopeCodec
// over PacketStream transports (MemBus, NATS, Kafka) preserving Delivery Ack/Nack/DLQ
// and supporting asynchronous MQ Request-Reply via protocol.Correlator.
package cloudevents

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/codec/json"
)

const (
	HeaderID            = "ce-id"
	HeaderSource        = "ce-source"
	HeaderSpecVersion   = "ce-specversion"
	HeaderType          = "ce-type"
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
	TraceParent     string          `json:"traceparent,omitempty"`
	ReplyTo         string          `json:"replyto,omitempty"`
	CorrelationID   string          `json:"correlationid,omitempty"`
	Data            json.RawMessage `json:"data,omitempty"`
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
		strings.Contains(strings.ToLower(head.Headers.Get("content-type")), "cloudevents")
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

func (c *ceCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
	if pkt == nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "nil CloudEvent packet").WithDomain(errors.DomainProtocol)
	}
	reg = c.registry(reg)
	var ev Event
	if len(pkt.Payload) > 0 {
		if err := json.Unmarshal(pkt.Payload, &ev); err != nil {
			return nil, nil, errors.Wrap(errors.CodeInvalidArgument, "invalid CloudEvent JSON", err).
				WithDomain(errors.DomainProtocol)
		}
	}
	if ev.Type == "" {
		ev.Type = pkt.Headers.Get(HeaderType)
	}
	if ev.ID == "" {
		ev.ID = pkt.Headers.Get(HeaderID)
	}
	if ev.ReplyTo == "" {
		ev.ReplyTo = pkt.Headers.Get(HeaderReplyTo)
	}
	if ev.CorrelationID == "" {
		ev.CorrelationID = pkt.Headers.Get(HeaderCorrelationID)
	}

	svc, meth := splitEventType(ev.Type)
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
		if len(ev.Data) > 0 {
			if err := ser.Unmarshal(ev.Data, target); err != nil {
				return nil, spec, err
			}
		}
		body = target
	} else if len(ev.Data) > 0 {
		var m map[string]any
		if err := ser.Unmarshal(ev.Data, &m); err == nil {
			body = m
		} else {
			body = ev.Data
		}
	}

	meta := pkt.Headers.Clone()
	if ev.TraceParent != "" {
		meta.Set(message.MetaTraceParent, ev.TraceParent)
	}
	if ev.ID != "" {
		meta.Set(HeaderID, ev.ID)
	}
	if ev.Type != "" {
		meta.Set(HeaderType, ev.Type)
	}
	if ev.ReplyTo != "" {
		meta.Set(HeaderReplyTo, ev.ReplyTo)
	}
	if ev.CorrelationID != "" {
		meta.Set(HeaderCorrelationID, ev.CorrelationID)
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
		Raw:      ev.Data,
		Delivery: pkt.Delivery,
	}, spec, nil
}

func (c *ceCodec) EncodeResponse(ctx context.Context, env *message.Envelope, respErr error, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if respErr != nil {
		ae := errors.From(respErr)
		env = &message.Envelope{
			Service: "argos.error",
			Method:  ae.Code.String(),
			Meta:    envMetaOrEmpty(env),
			Body: map[string]any{
				"code":        ae.Code.String(),
				"message":     ae.Message,
				"retryable":   ae.Retryable,
				"remediation": ae.Remediation,
			},
		}
	}
	return c.EncodeRequest(ctx, env, spec, reg)
}

func (c *ceCodec) EncodeRequest(_ context.Context, env *message.Envelope, spec *contract.OperationSpec, reg *codec.Registry) (*transport.Packet, error) {
	if env == nil {
		env = &message.Envelope{}
	}
	ser := c.registry(reg).DefaultSerializer
	var data json.RawMessage
	if env != nil && env.Body != nil {
		b, err := ser.Marshal(env.Body)
		if err != nil {
			return nil, err
		}
		data = b
	}

	evType := env.Service + "/" + env.Method
	if evType == "/" && spec != nil && spec.Operation != nil {
		evType = spec.Operation.FullMethod()
	}
	id := env.Meta.Get(HeaderID)
	if id == "" {
		// Unguessable, collision-resistant id (CloudEvents requires
		// source+id to be unique; a per-process counter repeats across
		// restarts and instances).
		var err error
		if id, err = newEventID(); err != nil {
			return nil, err
		}
	}

	ev := Event{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          c.source(),
		Type:            evType,
		DataContentType: ser.ContentType(),
		TraceParent:     envMetaOrEmpty(env).Get(message.MetaTraceParent),
		ReplyTo:         envMetaOrEmpty(env).Get(HeaderReplyTo),
		CorrelationID:   envMetaOrEmpty(env).Get(HeaderCorrelationID),
		Data:            data,
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}

	headers := envMetaOrEmpty(env).Clone()
	headers.Set("content-type", "application/cloudevents+json")
	headers.Set(HeaderID, ev.ID)
	headers.Set(HeaderType, ev.Type)
	headers.Set(HeaderSpecVersion, "1.0")
	if ev.ReplyTo != "" {
		headers.Set(HeaderReplyTo, ev.ReplyTo)
	}
	if ev.CorrelationID != "" {
		headers.Set(HeaderCorrelationID, ev.CorrelationID)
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

func (c *ceCodec) DecodeResponse(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, spec *contract.OperationSpec, reg *codec.Registry) (*message.Envelope, error) {
	reg = c.registry(reg)
	env, _, err := c.DecodeRequest(context.Background(), nil, pkt, nil, reg)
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
			return nil, errors.New(code, msg).WithRemediation(rem).WithRetryable(retryable)
		}
	}
	if spec != nil && spec.NewResponse != nil && len(env.Raw) > 0 {
		target := spec.NewResponse()
		if err := reg.DefaultSerializer.Unmarshal(env.Raw, target); err != nil {
			return nil, err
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
			var ev Event
			_ = json.Unmarshal(pkt.Payload, &ev)
			cid := ev.CorrelationID
			if cid == "" {
				cid = pkt.Headers.Get(HeaderCorrelationID)
			}
			if cid != "" {
				r.corr.Resolve(cid, pkt)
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
