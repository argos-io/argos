package kafkatransport_test

import (
	"context"
	stderrors "errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/cloudevents"
	kafkatransport "github.com/argos-io/argos/plugin/transport/kafka"
	"github.com/argos-io/argos/testing/argostest"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func startKfakeCluster(t *testing.T, topics ...string) ([]string, func()) {
	t.Helper()
	opts := []kfake.Opt{
		kfake.NumBrokers(1),
		kfake.AllowAutoTopicCreation(),
		kfake.GroupMinSessionTimeout(100 * time.Millisecond),
	}
	if len(topics) > 0 {
		opts = append(opts, kfake.SeedTopics(1, topics...))
	}
	c, err := kfake.NewCluster(opts...)
	if err != nil {
		t.Fatalf("kfake.NewCluster failed: %v", err)
	}
	return c.ListenAddrs(), func() { c.Close() }
}

func TestKafkaPacketTransportConformance(t *testing.T) {
	t.Parallel()

	brokers, stopCluster := startKfakeCluster(t)
	defer stopCluster()

	var seq atomic.Int32
	argostest.VerifyPacketTransport(t, func(t *testing.T) (transport.PacketStream, transport.PacketStream, func()) {
		topic := fmt.Sprintf("conf-topic-%d", seq.Add(1))
		ct, err := kafkatransport.NewClientTransport(kafkatransport.WithBrokers(brokers...))
		if err != nil {
			t.Fatalf("NewClientTransport failed: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		pub, err := ct.OpenPacketStream(ctx, transport.Target{Address: topic}, transport.StreamHead{Path: topic})
		if err != nil {
			cancel()
			_ = ct.Close(context.Background())
			t.Fatalf("OpenPacketStream failed: %v", err)
		}
		sub, err := ct.Subscribe(ctx, topic, "conf-group")
		if err != nil {
			cancel()
			_ = pub.Close()
			_ = ct.Close(context.Background())
			t.Fatalf("Subscribe failed: %v", err)
		}
		return sub, pub, func() {
			cancel()
			_ = pub.Close()
			_ = sub.Close()
			_ = ct.Close(context.Background())
		}
	})
}

func TestKafkaCloudEventsDeliveryAndDeadLetter(t *testing.T) {
	t.Parallel()

	topic := "orders.kafka.events"
	dlqTopic := topic + ".dlq"
	brokers, stopCluster := startKfakeCluster(t, topic, dlqTopic)
	defer stopCluster()

	proto := cloudevents.NewProtocol("urn:argos:kafka-test", nil)
	st, err := kafkatransport.NewServerTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(topic),
		kafkatransport.WithGroup("orders-group"),
		kafkatransport.WithDLQTopic(dlqTopic),
	)
	if err != nil {
		t.Fatalf("NewServerTransport failed: %v", err)
	}

	srv := server.New(
		server.WithDeferredDelivery(server.DeferredDeliveryOptions{MaxPending: 2, MaxWait: 10 * time.Second, SettleTimeout: 3 * time.Second}),
		server.WithTransports(st),
		server.WithProtocols(proto),
	)

	type orderEvent struct {
		OrderID string `json:"order_id"`
		Poison  bool   `json:"poison,omitempty"`
	}
	oneWayOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.Events",
			Name:    "Created",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(orderEvent) },
	}

	var attempts atomic.Int32
	processedCh := make(chan string, 4)
	handoff := make(chan message.DeferredDelivery, 1)
	if err := srv.RegisterUnary(oneWayOp, func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		ev := req.Body.(*orderEvent)
		if ev.OrderID == "deferred" {
			d, err := server.DeferDelivery(ctx)
			if err != nil {
				t.Errorf("defer: %v", err)
			}
			handoff <- d
			return nil, err
		}
		if ev.Poison {
			if err := req.Delivery.DeadLetter(ctx, stderrors.New("kafka-poison")); err != nil {
				t.Errorf("DeadLetter failed: %v", err)
			}
			processedCh <- "dlq:" + ev.OrderID
			return nil, nil
		}
		if attempts.Add(1) == 1 {
			if err := req.Delivery.Nack(ctx, message.NackOptions{Requeue: true, DelayMS: 15}); err != nil {
				t.Errorf("Nack failed: %v", err)
			}
			return nil, nil
		}
		if err := req.Delivery.Extend(ctx, 25); err != nil {
			t.Errorf("Extend failed: %v", err)
		}
		if err := req.Delivery.Ack(ctx); err != nil {
			t.Errorf("Ack failed: %v", err)
		}
		processedCh <- "ack:" + ev.OrderID
		return nil, nil
	}); err != nil {
		t.Fatalf("RegisterUnary failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()
	defer func() {
		_ = srv.Drain(context.Background())
		_ = st.Stop(context.Background())
		<-serveDone
	}()

	ct, err := kafkatransport.NewClientTransport(kafkatransport.WithBrokers(brokers...))
	if err != nil {
		t.Fatalf("NewClientTransport failed: %v", err)
	}
	defer ct.Close(context.Background())

	dlqSub, err := ct.Subscribe(ctx, dlqTopic, "")
	if err != nil {
		t.Fatalf("Subscribe DLQ failed: %v", err)
	}
	defer dlqSub.Close()

	pub, err := ct.OpenPacketStream(ctx, transport.Target{Address: topic}, transport.StreamHead{Path: topic})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	defer pub.Close()

	sendEvent := func(ev orderEvent) {
		pkt, err := proto.Codec().EncodeRequest(ctx, &message.Envelope{
			Service: "orders.Events",
			Method:  "Created",
			Pattern: message.PatternOneWay,
			Body:    &ev,
		}, oneWayOp, proto.CodecRegistry())
		if err != nil {
			t.Fatalf("EncodeRequest failed: %v", err)
		}
		if err := pub.WritePacket(ctx, pkt); err != nil {
			t.Fatalf("WritePacket failed: %v", err)
		}
	}

	sendEvent(orderEvent{OrderID: "k-100"})
	if got := <-processedCh; got != "ack:k-100" {
		t.Fatalf("expected ack:k-100 after Nack+Requeue, got %q", got)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 delivery attempts (Nack+Requeue then Ack), got %d", attempts.Load())
	}

	sendEvent(orderEvent{OrderID: "k-bad", Poison: true})
	if got := <-processedCh; got != "dlq:k-bad" {
		t.Fatalf("expected dlq:k-bad, got %q", got)
	}

	dlqPkt, err := dlqSub.ReadPacket(ctx)
	if err != nil {
		t.Fatalf("ReadPacket from DLQ failed: %v", err)
	}
	sendEvent(orderEvent{OrderID: "deferred"})
	argostest.VerifyDeferredDelivery(t, handoff)
	if dlqPkt.Headers.Get("argos-dlq-reason") != "kafka-poison" {
		t.Fatalf("unexpected Kafka DLQ reason: %q", dlqPkt.Headers.Get("argos-dlq-reason"))
	}
	if dlqPkt.Headers.Get("argos-dlq-origin-topic") != topic {
		t.Fatalf("unexpected Kafka DLQ origin topic: %q", dlqPkt.Headers.Get("argos-dlq-origin-topic"))
	}
}

func TestKafkaCloudEventsAsyncRequestReply(t *testing.T) {
	t.Parallel()

	reqTopic := "kafka.rpc.req"
	replyTopic := "kafka.rpc.reply"
	brokers, stopCluster := startKfakeCluster(t, reqTopic, replyTopic)
	defer stopCluster()

	proto := cloudevents.NewProtocol("urn:argos:kafka-rpc", nil)
	st, err := kafkatransport.NewServerTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(reqTopic),
		kafkatransport.WithGroup("kafka-rpc-workers"),
		kafkatransport.WithAllowedReplyPrefixes(replyTopic),
	)
	if err != nil {
		t.Fatalf("NewServerTransport failed: %v", err)
	}
	srv := server.New(
		server.WithTransports(st),
		server.WithProtocols(proto),
	)

	type checkReq struct {
		ID string `json:"id"`
	}
	type checkResp struct {
		OK string `json:"ok"`
	}
	rpcSpec := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "orders.RPC",
			Name:    "Check",
			Pattern: contract.PatternUnary,
			MQ:      &contract.MQBinding{Topic: reqTopic},
		},
		NewRequest:  func() any { return new(checkReq) },
		NewResponse: func() any { return new(checkResp) },
	}
	if err := srv.RegisterUnary(rpcSpec, func(ctx context.Context, env *message.Envelope) (*message.Envelope, error) {
		r := env.Body.(*checkReq)
		if env.Delivery != nil {
			_ = env.Delivery.Ack(ctx)
		}
		return &message.Envelope{
			Service: rpcSpec.Operation.Service,
			Method:  rpcSpec.Operation.Name,
			Meta:    env.Meta.Clone(),
			Body:    &checkResp{OK: "kafka:" + r.ID},
		}, nil
	}); err != nil {
		t.Fatalf("RegisterUnary failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()
	defer func() {
		_ = srv.Drain(context.Background())
		_ = st.Stop(context.Background())
		<-serveDone
	}()

	ct, err := kafkatransport.NewClientTransport(kafkatransport.WithBrokers(brokers...))
	if err != nil {
		t.Fatalf("NewClientTransport failed: %v", err)
	}
	defer ct.Close(context.Background())

	replySub, err := ct.Subscribe(ctx, replyTopic, "")
	if err != nil {
		t.Fatalf("Subscribe reply failed: %v", err)
	}
	defer replySub.Close()

	reqPub, err := ct.OpenPacketStream(ctx, transport.Target{Address: reqTopic}, transport.StreamHead{Path: reqTopic})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	defer reqPub.Close()

	rrCli := cloudevents.NewRequestReplyClient(ctx, proto, reqPub, replySub, replyTopic)
	defer rrCli.Close()

	resp, err := rrCli.Call(ctx, &message.Envelope{
		Service: rpcSpec.Operation.Service,
		Method:  rpcSpec.Operation.Name,
		Body:    &checkReq{ID: "job-88"},
	}, rpcSpec)
	if err != nil {
		t.Fatalf("RequestReply Call failed: %v", err)
	}
	if resp.Body.(*checkResp).OK != "kafka:job-88" {
		t.Fatalf("unexpected Kafka reply: %+v", resp.Body)
	}
}

func TestKafkaGracefulDrainZeroLoss(t *testing.T) {
	t.Parallel()

	topic := "kafka.drain.events"
	group := "kafka-drain-group"
	brokers, stopCluster := startKfakeCluster(t, topic)
	defer stopCluster()

	proto := cloudevents.NewProtocol("urn:argos:kafka-drain", nil)
	type jobMsg struct {
		Seq int `json:"seq"`
	}
	jobOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "jobs.Events",
			Name:    "Run",
			Pattern: contract.PatternOneWay,
		},
		NewRequest: func() any { return new(jobMsg) },
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Seed 2 initial records that will be held at the handler barrier during Drain(),
	// then produce 6 more records after Drain stops polling so Consumer #2 picks them up.
	prodCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("kgo.NewClient failed: %v", err)
	}
	defer prodCl.Close()

	produceSeqs := func(from, to int) {
		for i := from; i <= to; i++ {
			pkt, err := proto.Codec().EncodeRequest(ctx, &message.Envelope{
				Service: "jobs.Events",
				Method:  "Run",
				Pattern: message.PatternOneWay,
				Body:    &jobMsg{Seq: i},
			}, jobOp, proto.CodecRegistry())
			if err != nil {
				t.Fatalf("EncodeRequest[%d] failed: %v", i, err)
			}
			var hdrs []kgo.RecordHeader
			for k, vals := range pkt.Headers {
				for _, v := range vals {
					hdrs = append(hdrs, kgo.RecordHeader{Key: k, Value: []byte(v)})
				}
			}
			if err := prodCl.ProduceSync(ctx, &kgo.Record{
				Topic:   topic,
				Value:   pkt.Payload,
				Headers: hdrs,
			}).FirstErr(); err != nil {
				t.Fatalf("ProduceSync[%d] failed: %v", i, err)
			}
		}
	}
	produceSeqs(1, 8)

	var mu sync.Mutex
	seen := make(map[int]int)
	inBarrier := make(chan int, 8)
	releaseBarrier := make(chan struct{})

	makeServer := func(holdFirstTwo bool) (*server.Server, *kafkatransport.ServerTransport) {
		st, err := kafkatransport.NewServerTransport(
			kafkatransport.WithBrokers(brokers...),
			kafkatransport.WithTopic(topic),
			kafkatransport.WithGroup(group),
			kafkatransport.WithKafkaOpts(kgo.HeartbeatInterval(200*time.Millisecond), kgo.SessionTimeout(2*time.Second)),
		)
		if err != nil {
			t.Fatalf("NewServerTransport failed: %v", err)
		}
		srv := server.New(
			server.WithTransports(st),
			server.WithProtocols(proto),
		)
		_ = srv.RegisterUnary(jobOp, func(hCtx context.Context, env *message.Envelope) (*message.Envelope, error) {
			seq := env.Body.(*jobMsg).Seq
			if holdFirstTwo && seq <= 2 {
				inBarrier <- seq
				<-releaseBarrier
			}
			if err := env.Delivery.Ack(hCtx); err != nil {
				t.Errorf("Delivery.Ack[%d] failed: %v", seq, err)
			}
			mu.Lock()
			seen[seq]++
			mu.Unlock()
			return nil, nil
		})
		return srv, st
	}

	srv1, st1 := makeServer(true)
	ctx1, cancel1 := context.WithCancel(ctx)
	done1 := make(chan error, 1)
	go func() { done1 <- srv1.Serve(ctx1) }()

	// Wait for records 1 and 2 to be held inside handler execution.
	<-inBarrier
	<-inBarrier

	drainDone := make(chan error, 1)
	go func() {
		drainDone <- srv1.Drain(ctx)
	}()
	time.Sleep(50 * time.Millisecond)

	// Publish additional records 9 and 10 after Drain began stopping pollers.
	produceSeqs(9, 10)
	close(releaseBarrier)

	if err := <-drainDone; err != nil {
		t.Fatalf("srv1.Drain failed: %v", err)
	}
	cancel1()
	_ = st1.Stop(context.Background())
	<-done1

	// Resume consumption on a fresh Consumer #2 in the same consumer group.
	srv2, st2 := makeServer(false)
	ctx2, cancel2 := context.WithCancel(ctx)
	done2 := make(chan error, 1)
	go func() { done2 <- srv2.Serve(ctx2) }()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n >= 10 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancel2()
	_ = srv2.Drain(context.Background())
	_ = st2.Stop(context.Background())
	<-done2

	mu.Lock()
	defer mu.Unlock()
	for i := 1; i <= 10; i++ {
		if seen[i] == 0 {
			t.Fatalf("lost message seq=%d across drain (seen=%+v)", i, seen)
		}
	}
}
