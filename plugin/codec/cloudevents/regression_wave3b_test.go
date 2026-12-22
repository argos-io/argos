package cloudevents_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
)

type stubDelivery struct {
	acked atomic.Int32
	done  chan struct{}
}

func (d *stubDelivery) Ack(context.Context) error {
	if d.acked.Add(1) == 1 && d.done != nil {
		close(d.done)
	}
	return nil
}
func (d *stubDelivery) Nack(context.Context, message.NackOptions) error { return nil }
func (d *stubDelivery) Extend(context.Context, int64) error             { return nil }
func (d *stubDelivery) DeadLetter(context.Context, error) error         { return nil }

type chanPacketStream struct {
	in chan *transport.Packet
}

func (s *chanPacketStream) Context() context.Context                              { return context.Background() }
func (s *chanPacketStream) Head() transport.StreamHead                            { return transport.StreamHead{} }
func (s *chanPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *chanPacketStream) WritePacket(context.Context, *transport.Packet) error  { return nil }
func (s *chanPacketStream) Trailers() message.Metadata                            { return nil }
func (s *chanPacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *chanPacketStream) CloseWrite() error                                     { return nil }
func (s *chanPacketStream) Close() error                                          { return nil }
func (s *chanPacketStream) ReadPacket(ctx context.Context) (*transport.Packet, error) {
	select {
	case pkt := <-s.in:
		return pkt, nil
	case <-ctx.Done():
		return nil, errors.From(ctx.Err())
	}
}

func TestCloudEventsWave3BRegressions(t *testing.T) {
	t.Parallel()

	p := cloudevents.NewProtocol("urn:argos:server", nil)
	c := p.Codec()
	reg := p.CodecRegistry()

	// 1. Reject _mcp service in DecodeRequest.
	_, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/cloudevents+json"}},
		Payload: []byte(`{"specversion":"1.0","id":"1","source":"urn:c","type":"_mcp/tools/list"}`),
	}, nil, reg)
	if errors.CodeOf(err) != errors.CodeUnimplemented {
		t.Fatalf("DecodeRequest(_mcp): want UNIMPLEMENTED, got %v", err)
	}

	// 2. Preserve subject, time, dataschema, extensions, and peer.HeaderCorrelationID.
	reqPkt, err := c.EncodeRequest(t.Context(), &message.Envelope{
		Service: "orders",
		Method:  "Create",
		Meta: message.Metadata{
			peer.HeaderCorrelationID:    {"corr-42"},
			cloudevents.HeaderSubject:   {"order/42"},
			cloudevents.HeaderTime:      {"2026-12-22T12:00:00Z"},
			cloudevents.HeaderDataSchema: {"https://example.com/schema/order.json"},
			"ce-tenantid":               {"tenant-a"},
		},
		Body: map[string]any{"ok": true},
	}, nil, reg)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if reqPkt.Headers.Get(cloudevents.HeaderCorrelationID) != "corr-42" {
		t.Fatalf("expected ce-correlationid=corr-42, got %q", reqPkt.Headers.Get(cloudevents.HeaderCorrelationID))
	}
	var rawEv map[string]any
	if err := json.Unmarshal(reqPkt.Payload, &rawEv); err != nil {
		t.Fatalf("unmarshal raw event: %v", err)
	}
	if rawEv["subject"] != "order/42" || rawEv["time"] != "2026-12-22T12:00:00Z" || rawEv["dataschema"] != "https://example.com/schema/order.json" || rawEv["tenantid"] != "tenant-a" {
		t.Fatalf("missing attributes in encoded CloudEvent: %+v", rawEv)
	}
	decEnv, _, err := c.DecodeRequest(t.Context(), nil, &transport.Packet{
		Headers: message.Metadata{"content-type": {"application/cloudevents+json"}},
		Payload: reqPkt.Payload,
	}, nil, reg)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if decEnv.Meta.Get(cloudevents.HeaderSubject) != "order/42" ||
		decEnv.Meta.Get(cloudevents.HeaderTime) != "2026-12-22T12:00:00Z" ||
		decEnv.Meta.Get(cloudevents.HeaderDataSchema) != "https://example.com/schema/order.json" ||
		decEnv.Meta.Get("ce-tenantid") != "tenant-a" ||
		decEnv.Meta.Get(peer.HeaderCorrelationID) != "corr-42" {
		t.Fatalf("missing metadata after DecodeRequest: %+v", decEnv.Meta)
	}

	// 3. EncodeResponse restores reply metadata from RequestMetaFromContext while emitting fresh id/source.
	reqMeta := message.Metadata{
		cloudevents.HeaderID:            {"client-id-123"},
		cloudevents.HeaderSource:        {"urn:client:src"},
		cloudevents.HeaderReplyTo:       {"orders.reply"},
		cloudevents.HeaderCorrelationID: {"cid-999"},
	}
	rCtx := codec.WithRequestMeta(t.Context(), reqMeta)
	respPkt, err := c.EncodeResponse(rCtx, &message.Envelope{
		Service: "orders",
		Method:  "Create",
		Meta:    reqMeta.Clone(),
		Body:    map[string]any{"done": true},
	}, nil, nil, reg)
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if respPkt.Headers.Get(cloudevents.HeaderID) == "client-id-123" || respPkt.Headers.Get(cloudevents.HeaderSource) != "urn:argos:server" {
		t.Fatalf("EncodeResponse echoed client id/source: id=%q source=%q", respPkt.Headers.Get(cloudevents.HeaderID), respPkt.Headers.Get(cloudevents.HeaderSource))
	}
	if respPkt.Headers.Get(cloudevents.HeaderReplyTo) != "orders.reply" || respPkt.Headers.Get(cloudevents.HeaderCorrelationID) != "cid-999" || respPkt.Attrs["mq.reply_to"] != "orders.reply" {
		t.Fatalf("EncodeResponse dropped reply meta: headers=%+v attrs=%+v", respPkt.Headers, respPkt.Attrs)
	}

	// 4. Error details round-trip.
	wantErr := errors.New(errors.CodeInvalidArgument, "bad").
		WithDetails(errors.Detail{Type: "test.v1.Reason", Value: []byte("abc"), Debug: map[string]any{"k": "v"}})
	errPkt, err := c.EncodeResponse(rCtx, nil, wantErr, nil, reg)
	if err != nil {
		t.Fatalf("EncodeResponse(err): %v", err)
	}
	if errPkt.Headers.Get(cloudevents.HeaderCorrelationID) != "cid-999" || errPkt.Headers.Get(cloudevents.HeaderReplyTo) != "orders.reply" {
		t.Fatalf("error reply lost correlation/replyto: %+v", errPkt.Headers)
	}
	_, decErr := c.DecodeResponse(t.Context(), nil, errPkt, nil, reg)
	ae := errors.From(decErr)
	if ae.Code != errors.CodeInvalidArgument || len(ae.Details) != 1 || ae.Details[0].Type != "test.v1.Reason" || string(ae.Details[0].Value) != "abc" || ae.Details[0].Debug["k"] != "v" {
		t.Fatalf("unexpected decoded error details: %+v", ae)
	}

	// 5. RequestReplyClient acks unmatched/late replies and replies without cid.
	replyCh := make(chan *transport.Packet, 2)
	rr := cloudevents.NewRequestReplyClient(t.Context(), p, &chanPacketStream{}, &chanPacketStream{in: replyCh}, "reply.topic")
	d1 := &stubDelivery{done: make(chan struct{})}
	d2 := &stubDelivery{done: make(chan struct{})}
	replyCh <- &transport.Packet{
		Headers:  message.Metadata{"content-type": {"application/cloudevents+json"}},
		Payload:  []byte(`{"specversion":"1.0","id":"u1","source":"urn:s","type":"orders/R","correlationid":"late-cid"}`),
		Delivery: d1,
	}
	replyCh <- &transport.Packet{
		Headers:  message.Metadata{"content-type": {"application/cloudevents+json"}},
		Payload:  []byte(`{"specversion":"1.0","id":"u2","source":"urn:s","type":"orders/R"}`),
		Delivery: d2,
	}
	<-d1.done
	<-d2.done
	rr.Close()
	if d1.acked.Load() != 1 || d2.acked.Load() != 1 {
		t.Fatalf("expected unmatched/empty-cid replies acked, got d1=%d d2=%d", d1.acked.Load(), d2.acked.Load())
	}
}
