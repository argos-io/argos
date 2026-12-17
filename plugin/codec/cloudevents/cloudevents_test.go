package cloudevents_test

import (
	"bytes"
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
	"github.com/argos-io/argos/testing/argostest"
)

type orderEvent struct {
	OrderID string `json:"order_id"`
}
type orderReply struct {
	Status string `json:"status"`
}

func TestCloudEventsVerifyCodecConformance(t *testing.T) {
	t.Parallel()

	proto := cloudevents.NewProtocol("urn:argos:conformance", nil)
	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.RPC",
			Name:    "Check",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return new(orderEvent) },
		NewResponse: func() any { return new(orderReply) },
	}
	reqEnv := &message.Envelope{
		Service: "orders.RPC",
		Method:  "Check",
		Pattern: message.PatternUnary,
		Body:    &orderEvent{OrderID: "ord-1"},
	}
	respEnv := &message.Envelope{
		Service: "orders.RPC",
		Method:  "Check",
		Pattern: message.PatternUnary,
		Body:    &orderReply{Status: "ok"},
	}
	argostest.VerifyCodec(t, proto, spec, reqEnv, respEnv)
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
	if pkt.Headers.Get(cloudevents.HeaderSource) != "urn:argos:test" {
		t.Fatalf("expected ce-source header populated, got %q", pkt.Headers.Get(cloudevents.HeaderSource))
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

	// 2. Async Split-Channel MQ Request-Reply via RequestReplyClient (verifying reply Delivery.Ack)
	acksBefore := broker.AckedCount()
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

	workerAcked := make(chan struct{}, 1)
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
			_ = inPkt.Delivery.Ack(ctx)
			select {
			case workerAcked <- struct{}{}:
			default:
			}
			_ = broker.Publish(ctx, replyTo, outPkt)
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
	<-workerAcked
	// Both the request packet (acked by worker) and the reply packet (acked by RequestReplyClient) must be acked.
	if gotAcks := broker.AckedCount() - acksBefore; gotAcks != 2 {
		t.Fatalf("expected both request and reply packets Acked (2 acks), got %d", gotAcks)
	}
}

func TestCloudEventsBinaryModeDataBase64AndAttributeValidation(t *testing.T) {
	t.Parallel()

	// 1. Binary Content Mode DecodeRequest & DecodeResponse.
	proto := cloudevents.NewProtocol("urn:argos:bin", nil)
	spec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.Events",
			Name:    "Created",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return new(orderEvent) },
		NewResponse: func() any { return new(orderReply) },
	}
	contracts := contract.NewRegistry()
	_ = contracts.Register(spec)

	binReqPkt := &transport.Packet{
		Headers: message.Metadata{
			"content-type":                {"application/json"},
			cloudevents.HeaderSpecVersion: {"1.0"},
			cloudevents.HeaderID:          {"evt-bin-1"},
			cloudevents.HeaderSource:      {"urn:external:producer"},
			cloudevents.HeaderType:        {"orders.Events/Created"},
		},
		Payload: []byte(`{"order_id":"ord-bin-42"}`),
	}
	decReq, _, err := proto.Codec().DecodeRequest(t.Context(), nil, binReqPkt, contracts, proto.CodecRegistry())
	if err != nil {
		t.Fatalf("Binary Content Mode DecodeRequest failed: %v", err)
	}
	if decReq.Body.(*orderEvent).OrderID != "ord-bin-42" || decReq.Meta.Get(cloudevents.HeaderSource) != "urn:external:producer" {
		t.Fatalf("unexpected Binary Content Mode decoded request: %+v", decReq)
	}

	binRespPkt := &transport.Packet{
		Headers: message.Metadata{
			"content-type":                {"application/json"},
			cloudevents.HeaderSpecVersion: {"1.0"},
			cloudevents.HeaderID:          {"evt-bin-2"},
			cloudevents.HeaderSource:      {"urn:external:responder"},
			cloudevents.HeaderType:        {"orders.Events/Created"},
		},
		Payload: []byte(`{"status":"bin-ok"}`),
	}
	decResp, err := proto.Codec().DecodeResponse(t.Context(), nil, binRespPkt, spec, proto.CodecRegistry())
	if err != nil || decResp.Body.(*orderReply).Status != "bin-ok" {
		t.Fatalf("Binary Content Mode DecodeResponse failed: resp=%+v err=%v", decResp, err)
	}

	// 2. Structured Content Mode with binary serializer uses data_base64.
	rawReg := codec.NewRegistry() // DefaultSerializer is RawSerializer (application/octet-stream)
	binProto := cloudevents.NewProtocol("urn:argos:raw", rawReg)
	rawSpec := &contract.OperationSpec{
		Operation:   &contract.Operation{Service: "bin.Svc", Name: "Put", Pattern: contract.PatternUnary},
		NewRequest:  func() any { var b []byte; return &b },
		NewResponse: func() any { var b []byte; return &b },
	}
	rawContracts := contract.NewRegistry()
	_ = rawContracts.Register(rawSpec)
	wantBytes := []byte{0x00, 0xFF, 0x10, 0x80, 'A', 'R', 'G'}

	encPkt, err := binProto.Codec().EncodeRequest(t.Context(), &message.Envelope{
		Service: "bin.Svc",
		Method:  "Put",
		Body:    wantBytes,
	}, rawSpec, binProto.CodecRegistry())
	if err != nil {
		t.Fatalf("EncodeRequest binary payload: %v", err)
	}
	var wireEv cloudevents.Event
	if err := json.Unmarshal(encPkt.Payload, &wireEv); err != nil {
		t.Fatalf("json.Unmarshal Event: %v", err)
	}
	if len(wireEv.Data) != 0 || !bytes.Equal(wireEv.DataBase64, wantBytes) {
		t.Fatalf("expected data_base64=%v and empty data, got data=%s data_base64=%v", wantBytes, wireEv.Data, wireEv.DataBase64)
	}
	decBinEnv, _, err := binProto.Codec().DecodeRequest(t.Context(), nil, encPkt, rawContracts, binProto.CodecRegistry())
	if err != nil || !bytes.Equal(*decBinEnv.Body.(*[]byte), wantBytes) {
		t.Fatalf("DecodeRequest data_base64 mismatch: body=%v err=%v", decBinEnv, err)
	}

	// 3. Required CloudEvents v1.0 attribute validation -> CodeInvalidArgument.
	for _, badJSON := range []string{
		`{"specversion":"0.3","id":"1","source":"urn:s","type":"a/b"}`,
		`{"id":"1","source":"urn:s","type":"a/b"}`,
		`{"specversion":"1.0","source":"urn:s","type":"a/b"}`,
		`{"specversion":"1.0","id":"1","type":"a/b"}`,
		`{"specversion":"1.0","id":"1","source":"urn:s"}`,
		`{"specversion":"1.0","id":"1","source":"urn:s","type":"a/b","data":{},"data_base64":"AQID"}`,
	} {
		_, _, err := proto.Codec().DecodeRequest(t.Context(), nil, &transport.Packet{
			Headers: message.Metadata{"content-type": {"application/cloudevents+json"}},
			Payload: []byte(badJSON),
		}, contracts, proto.CodecRegistry())
		if errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("bad event %s: expected CodeInvalidArgument, got %v", badJSON, err)
		}
	}
}
