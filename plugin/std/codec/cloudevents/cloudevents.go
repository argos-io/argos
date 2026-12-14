// Package cloudevents implements Argos Stack 6: CloudEvents v1.0 EnvelopeCodec
// over PacketStream transports (MemBus, NATS, Kafka) preserving Delivery Ack/Nack/DLQ
// and supporting asynchronous MQ Request-Reply via protocol.Correlator.
package cloudevents

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
	jsoncodec "github.com/argos-io/argos/plugin/std/codec/json"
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
	seq    atomic.Uint64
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

func (p *Protocol) NewFramer() transport.Framer            { return nil } // Native PacketStream
func (p *Protocol) Codec() codec.EnvelopeCodec             { return &ceCodec{proto: p} }
func (p *Protocol) CodecRegistry() *codec.Registry         { return p.reg }
func (p *Protocol) Handshaker() protocol.Handshaker        { return nil }
func (p *Protocol) ControlHandler() protocol.ControlHandler { return nil }

type ceCodec struct {
	proto *Protocol
}

func (c *ceCodec) Name() string { return "cloudevents" }

func (c *ceCodec) DecodeRequest(_ context.Context, _ transport.PacketStream, pkt *transport.Packet, lookup contract.OperationLookup, reg *codec.Registry) (*message.Envelope, *contract.OperationSpec, error) {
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
	ser := reg.DefaultSerializer
	if ser == nil {
		ser = jsoncodec.Serializer{}
	}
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
	id := ""
	if env != nil {
		id = env.Meta.Get(HeaderID)
	}
	if id == "" {
		id = fmt.Sprintf("ce-%d", c.proto.seq.Add(1))
	}

	ev := Event{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          c.proto.source,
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
	env, _, err := c.DecodeRequest(context.Background(), nil, pkt, nil, reg)
	if err != nil {
		return nil, err
	}
	if env.Service == "argos.error" {
		if m, ok := env.Body.(map[string]any); ok {
			code, _ := errors.ParseCode(fmt.Sprint(m["code"]))
			return nil, errors.New(code, fmt.Sprint(m["message"])).
				WithRemediation(fmt.Sprint(m["remediation"]))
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
	seq        atomic.Uint64
	writeMu    sync.Mutex
	done       chan struct{}
}

// NewRequestReplyClient starts consuming replyStream to resolve asynchronous requests sent on pubStream.
func NewRequestReplyClient(ctx context.Context, proto *Protocol, pubStream, replyStream transport.PacketStream, replyTopic string) *RequestReplyClient {
	r := &RequestReplyClient{
		proto:      proto,
		pubStream:  pubStream,
		replyTopic: replyTopic,
		corr:       protocol.NewCorrelator[string](),
		done:       make(chan struct{}),
	}
	go func() {
		defer close(r.done)
		for {
			pkt, err := replyStream.ReadPacket(ctx)
			if err != nil {
				r.corr.Close(err)
				return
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
	cid := fmt.Sprintf("mq-corr-%d", r.seq.Add(1))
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

func (r *RequestReplyClient) Close() {
	r.corr.Close(io.EOF)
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
