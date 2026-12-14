package cloudevents_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/codec/cloudevents"
	"github.com/argos-io/argos/testing/argostest"
)

type orderEvent struct {
	OrderID string `json:"order_id"`
}
type orderReply struct {
	Status string `json:"status"`
}

func TestCloudEventsOneWayDeliveryAndAsyncRequestReply(t *testing.T) {
	t.Parallel()

	broker := argostest.NewMemBusBroker()
	defer broker.Close(context.Background())

	proto := cloudevents.NewProtocol("urn:argos:test", nil)

	// 1. OneWay Pub/Sub with Nack(Requeue) -> Ack
	srv := server.New(
		server.WithTransports(broker),
		server.WithProtocols(proto),
	)

	var attempts atomic.Int32
	oneWayOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.Events",
			Name:    "Created",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(orderEvent) },
	}
	ackedDone := make(chan string, 1)
	_ = srv.RegisterUnary(oneWayOp, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		n := attempts.Add(1)
		ev := req.Body.(*orderEvent)
		if n == 1 {
			_ = req.Delivery.Nack(ctx, message.NackOptions{Requeue: true})
			return nil, nil
		}
		_ = req.Delivery.Ack(ctx)
		ackedDone <- ev.OrderID
		return nil, nil
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()
	if err := broker.WaitSubscriber(ctx, "*"); err != nil {
		t.Fatalf("WaitSubscriber failed: %v", err)
	}

	pub, err := broker.OpenPacketStream(ctx, transport.Target{Address: "orders.created"}, transport.StreamHead{Path: "orders.created"})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	pkt, err := proto.Codec().EncodeRequest(ctx, &message.Envelope{
		Service: "orders.Events",
		Method:  "Created",
		Pattern: message.PatternOneWay,
		Body:    &orderEvent{OrderID: "ord-555"},
	}, oneWayOp, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest failed: %v", err)
	}
	if err := pub.WritePacket(ctx, pkt); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if got := <-ackedDone; got != "ord-555" {
		t.Fatalf("expected acked ord-555, got %q", got)
	}
	if broker.NackedCount() != 1 || broker.AckedCount() != 1 {
		t.Fatalf("expected 1 nack and 1 ack, got nack=%d ack=%d", broker.NackedCount(), broker.AckedCount())
	}

	// 2. Async Split-Channel MQ Request-Reply via RequestReplyClient
	reqTopic := "orders.rpc.req"
	replyTopic := "orders.rpc.reply"
	reqSub := broker.Subscribe(ctx, reqTopic, "rpc-workers")
	replySub := broker.Subscribe(ctx, replyTopic, "rpc-client")

	rpcSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.RPC",
			Name:    "Check",
			Pattern: contract.PatternUnary,
			MQ:      &contract.MQBinding{Topic: reqTopic},
		},
		NewRequest:  func() any { return new(orderEvent) },
		NewResponse: func() any { return new(orderReply) },
	}
	reg := contract.NewRegistry()
	_ = reg.Register(rpcSpec)

	go func() {
		for {
			inPkt, err := reqSub.ReadPacket(ctx)
			if err != nil {
				return
			}
			inEnv, _, err := proto.Codec().DecodeRequest(ctx, reqSub, inPkt, reg, proto.CodecRegistry())
			if err != nil {
				continue
			}
			replyTo := inEnv.Meta.Get(cloudevents.HeaderReplyTo)
			cid := inEnv.Meta.Get(cloudevents.HeaderCorrelationID)
			respEnv := &message.Envelope{
				Service: rpcSpec.Operation.Service,
				Method:  rpcSpec.Operation.Name,
				Meta: message.Metadata{
					cloudevents.HeaderCorrelationID: []string{cid},
				},
				Body: &orderReply{Status: "checked:" + inEnv.Body.(*orderEvent).OrderID},
			}
			outPkt, _ := proto.Codec().EncodeResponse(ctx, respEnv, nil, rpcSpec, proto.CodecRegistry())
			_ = broker.Publish(ctx, replyTo, outPkt)
			_ = inPkt.Delivery.Ack(ctx)
		}
	}()

	reqPub, _ := broker.OpenPacketStream(ctx, transport.Target{Address: reqTopic}, transport.StreamHead{Path: reqTopic})
	rrCli := cloudevents.NewRequestReplyClient(ctx, proto, reqPub, replySub, replyTopic)
	defer rrCli.Close()

	resp, err := rrCli.Call(ctx, &message.Envelope{
		Service: rpcSpec.Operation.Service,
		Method:  rpcSpec.Operation.Name,
		Body:    &orderEvent{OrderID: "ord-999"},
	}, rpcSpec)
	if err != nil {
		t.Fatalf("RequestReply Call failed: %v", err)
	}
	if resp.Body.(*orderReply).Status != "checked:ord-999" {
		t.Fatalf("unexpected MQ reply: %+v", resp.Body)
	}
	_ = errors.CodeOK
}
