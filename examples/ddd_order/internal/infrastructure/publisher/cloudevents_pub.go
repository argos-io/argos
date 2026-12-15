// Package publisher provides the infrastructure CloudEvents adapter implementing
// the Application EventPublisher outbound port.
package publisher

import (
	"context"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	apporder "github.com/argos-io/argos/examples/ddd_order/internal/application/order"
	domain "github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
)

type CloudEventsPublisher struct {
	tr    transport.ClientTransport
	proto *cloudevents.Protocol
}

var _ apporder.EventPublisher = (*CloudEventsPublisher)(nil)

func NewCloudEventsPublisher(tr transport.ClientTransport, proto *cloudevents.Protocol) *CloudEventsPublisher {
	return &CloudEventsPublisher{tr: tr, proto: proto}
}

func (p *CloudEventsPublisher) PublishOrderCreated(ctx context.Context, ev domain.OrderCreatedEvent) error {
	return p.publish(ctx, "ddd.order.created", "OrderCreated", &ev)
}

func (p *CloudEventsPublisher) PublishOrderCanceled(ctx context.Context, ev domain.OrderCanceledEvent) error {
	return p.publish(ctx, "ddd.order.canceled", "OrderCanceled", &ev)
}

func (p *CloudEventsPublisher) publish(ctx context.Context, topic, method string, body any) error {
	ps, err := p.tr.OpenPacketStream(ctx, transport.Target{Address: topic}, transport.StreamHead{Path: topic})
	if err != nil {
		return err
	}
	defer ps.Close()

	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "ddd.order.v1.OrderEvents",
			Name:    method,
			Pattern: contract.PatternOneWay,
		},
	}
	pkt, err := p.proto.Codec().EncodeRequest(ctx, &message.Envelope{
		Service: "ddd.order.v1.OrderEvents",
		Method:  method,
		Pattern: message.PatternOneWay,
		Body:    body,
	}, spec, p.proto.CodecRegistry())
	if err != nil {
		return err
	}
	return ps.WritePacket(ctx, pkt)
}
