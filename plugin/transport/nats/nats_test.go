package natstransport_test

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
	natstransport "github.com/argos-io/argos/plugin/transport/nats"
	"github.com/argos-io/argos/testing/argostest"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startEmbeddedNATSServer(t *testing.T) (string, func()) {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("natsserver.NewServer failed: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		ns.Shutdown()
		t.Fatal("embedded nats-server failed to become ready")
	}
	return ns.ClientURL(), func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	}
}

func TestNATSPacketTransportConformance(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	var seq atomic.Int32
	argostest.VerifyPacketTransport(t, func(t *testing.T) (transport.PacketStream, transport.PacketStream, func()) {
		subj := fmt.Sprintf("conf.subj.%d", seq.Add(1))
		ct, err := natstransport.NewClientTransport(natstransport.WithURL(url))
		if err != nil {
			t.Fatalf("NewClientTransport failed: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		sub, err := ct.Subscribe(ctx, subj, "conf-grp")
		if err != nil {
			cancel()
			_ = ct.Close(context.Background())
			t.Fatalf("Subscribe failed: %v", err)
		}
		pub, err := ct.OpenPacketStream(ctx, transport.Target{Address: subj}, transport.StreamHead{Path: subj})
		if err != nil {
			cancel()
			_ = sub.Close()
			_ = ct.Close(context.Background())
			t.Fatalf("OpenPacketStream failed: %v", err)
		}
		return sub, pub, func() {
			cancel()
			_ = pub.Close()
			_ = sub.Close()
			_ = ct.Close(context.Background())
		}
	})
}

func TestNATSJetStreamDeliveryAndDeadLetter(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "orders.events"
	dlqSubj := "dlq.orders.events"
	proto := cloudevents.NewProtocol("urn:argos:nats-test", nil)

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithJetStream("ORDERS_STREAM", "orders-worker"),
		natstransport.WithDLQSubject(dlqSubj),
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
			if err := req.Delivery.DeadLetter(ctx, stderrors.New("poison-order")); err != nil {
				t.Errorf("DeadLetter failed: %v", err)
			}
			processedCh <- "dlq:" + ev.OrderID
			return nil, nil
		}
		if attempts.Add(1) == 1 {
			if err := req.Delivery.Nack(ctx, message.NackOptions{Requeue: true, DelayMS: 20}); err != nil {
				t.Errorf("Nack failed: %v", err)
			}
			return nil, nil
		}
		if err := req.Delivery.Extend(ctx, 50); err != nil {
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

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()
	defer func() {
		_ = srv.Drain(context.Background())
		_ = st.Stop(context.Background())
		<-serveDone
	}()

	// Inspect DLQ and publish through JetStream ClientTransport
	ct, err := natstransport.NewClientTransport(
		natstransport.WithURL(url),
		natstransport.WithJetStream("ORDERS_STREAM", ""),
	)
	if err != nil {
		t.Fatalf("NewClientTransport failed: %v", err)
	}
	defer ct.Close(context.Background())

	dlqStream, err := ct.Subscribe(ctx, dlqSubj, "")
	if err != nil {
		t.Fatalf("DLQ Subscribe failed: %v", err)
	}
	defer dlqStream.Close()

	// Wait briefly for JetStream stream creation by ServerTransport before publishing.
	pub, err := ct.OpenPacketStream(ctx, transport.Target{Address: subject}, transport.StreamHead{Path: subject})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	defer pub.Close()

	waitStream := func() {
		nc, _ := nats.Connect(url)
		defer nc.Close()
		js, _ := jetstream.New(nc)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := js.Consumer(ctx, "ORDERS_STREAM", "orders-worker"); err == nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("JetStream consumer was not created in time")
	}
	waitStream()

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

	sendEvent(orderEvent{OrderID: "ord-100"})
	if got := <-processedCh; got != "ack:ord-100" {
		t.Fatalf("expected ack:ord-100 after Nack+Requeue, got %q", got)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 delivery attempts (Nack then Ack), got %d", attempts.Load())
	}

	sendEvent(orderEvent{OrderID: "ord-bad", Poison: true})
	if got := <-processedCh; got != "dlq:ord-bad" {
		t.Fatalf("expected dlq:ord-bad, got %q", got)
	}

	dlqCtx, dlqCancel := context.WithTimeout(ctx, 3*time.Second)
	defer dlqCancel()
	dlqPkt, err := dlqStream.ReadPacket(dlqCtx)
	if err != nil {
		t.Fatalf("ReadPacket on DLQ failed: %v", err)
	}
	sendEvent(orderEvent{OrderID: "deferred"})
	argostest.VerifyDeferredDelivery(t, handoff)
	if dlqPkt.Headers.Get("argos-dlq-reason") != "poison-order" {
		t.Fatalf("unexpected DLQ reason header: %q", dlqPkt.Headers.Get("argos-dlq-reason"))
	}
	if dlqPkt.Headers.Get("argos-dlq-origin-subject") != subject {
		t.Fatalf("unexpected DLQ origin subject: %q", dlqPkt.Headers.Get("argos-dlq-origin-subject"))
	}
}

func TestNATSCloudEventsAsyncRequestReply(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	reqSubject := "rpc.check.req"
	replySubject := "rpc.check.reply"
	proto := cloudevents.NewProtocol("urn:argos:nats-rpc", nil)

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(reqSubject),
		natstransport.WithQueueGroup("rpc-workers"),
		natstransport.WithAllowedReplyPrefixes(replySubject),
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
			MQ:      &contract.MQBinding{Topic: reqSubject},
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
			Body:    &checkResp{OK: "nats:" + r.ID},
		}, nil
	}); err != nil {
		t.Fatalf("RegisterUnary failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()
	defer func() {
		_ = srv.Drain(context.Background())
		_ = st.Stop(context.Background())
		<-serveDone
	}()

	ct, err := natstransport.NewClientTransport(natstransport.WithURL(url))
	if err != nil {
		t.Fatalf("NewClientTransport failed: %v", err)
	}
	defer ct.Close(context.Background())

	replySub, err := ct.Subscribe(ctx, replySubject, "")
	if err != nil {
		t.Fatalf("Subscribe reply failed: %v", err)
	}
	defer replySub.Close()

	reqPub, err := ct.OpenPacketStream(ctx, transport.Target{Address: reqSubject}, transport.StreamHead{Path: reqSubject})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	defer reqPub.Close()

	// Wait briefly until server subscription is active on embedded NATS.
	deadline := time.Now().Add(time.Second)
	for st.Ready(ctx) != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)

	rrCli := cloudevents.NewRequestReplyClient(ctx, proto, reqPub, replySub, replySubject)
	defer rrCli.Close()

	resp, err := rrCli.Call(ctx, &message.Envelope{
		Service: rpcSpec.Operation.Service,
		Method:  rpcSpec.Operation.Name,
		Body:    &checkReq{ID: "job-77"},
	}, rpcSpec)
	if err != nil {
		t.Fatalf("RequestReply Call failed: %v", err)
	}
	if resp.Body.(*checkResp).OK != "nats:job-77" {
		t.Fatalf("unexpected NATS reply: %+v", resp.Body)
	}
}

func TestNATSJetStreamGracefulDrainZeroLoss(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "drain.events"
	streamName := "DRAIN_STREAM"
	durable := "drain-worker"
	const totalMsgs = 10

	// Pre-create stream and publish 10 persistent messages BEFORE any consumer starts.
	pubNC, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("nats.Connect failed: %v", err)
	}
	defer pubNC.Close()
	pubJS, err := jetstream.New(pubNC)
	if err != nil {
		t.Fatalf("jetstream.New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if _, err := pubJS.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
	}); err != nil {
		t.Fatalf("CreateOrUpdateStream failed: %v", err)
	}

	proto := cloudevents.NewProtocol("urn:argos:drain-test", nil)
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
	for i := 1; i <= totalMsgs; i++ {
		pkt, err := proto.Codec().EncodeRequest(ctx, &message.Envelope{
			Service: "jobs.Events",
			Method:  "Run",
			Pattern: message.PatternOneWay,
			Body:    &jobMsg{Seq: i},
		}, jobOp, proto.CodecRegistry())
		if err != nil {
			t.Fatalf("EncodeRequest[%d] failed: %v", i, err)
		}
		m := nats.NewMsg(subject)
		m.Data = pkt.Payload
		m.Header = make(nats.Header)
		for k, vals := range pkt.Headers {
			m.Header[k] = vals
		}
		if _, err := pubJS.PublishMsg(ctx, m); err != nil {
			t.Fatalf("PublishMsg[%d] failed: %v", i, err)
		}
	}

	// Track processed sequences across Consumer #1 (drained mid-stream) and Consumer #2 (resumed).
	var mu sync.Mutex
	seen := make(map[int]int)
	inBarrier := make(chan int, totalMsgs)
	releaseBarrier := make(chan struct{})

	makeServer := func(holdFirstThree bool) (*server.Server, *natstransport.ServerTransport) {
		st, err := natstransport.NewServerTransport(
			natstransport.WithURL(url),
			natstransport.WithSubject(subject),
			natstransport.WithJetStream(streamName, durable),
			natstransport.WithAckWait(5*time.Second),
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
			if holdFirstThree && seq <= 3 {
				inBarrier <- seq
				<-releaseBarrier
			}
			if err := env.Delivery.Ack(hCtx); err != nil {
				t.Errorf("Delivery.Ack failed for seq %d: %v", seq, err)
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

	// Wait until 3 messages are actively inside the handler barrier.
	for i := 0; i < 3; i++ {
		<-inBarrier
	}

	// Start draining srv1 while messages 1..3 are still executing in-flight.
	drainDone := make(chan error, 1)
	go func() {
		drainDone <- srv1.Drain(ctx)
	}()
	time.Sleep(50 * time.Millisecond)

	// Unblock in-flight handlers; they MUST finish and Ack cleanly BEFORE Drain finishes.
	close(releaseBarrier)
	if err := <-drainDone; err != nil {
		t.Fatalf("srv1.Drain failed: %v", err)
	}
	cancel1()
	_ = st1.Stop(context.Background())
	<-done1

	// Start Consumer #2 on the exact same durable consumer to finish all remaining messages.
	srv2, st2 := makeServer(false)
	ctx2, cancel2 := context.WithCancel(ctx)
	done2 := make(chan error, 1)
	go func() { done2 <- srv2.Serve(ctx2) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n == totalMsgs {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel2()
	_ = srv2.Drain(context.Background())
	_ = st2.Stop(context.Background())
	<-done2

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != totalMsgs {
		t.Fatalf("expected all %d messages processed across drain with 0 loss, got %d (%+v)", totalMsgs, len(seen), seen)
	}
	for i := 1; i <= totalMsgs; i++ {
		if seen[i] != 1 {
			t.Fatalf("message seq=%d processed %d times (expected 1)", i, seen[i])
		}
	}
}
