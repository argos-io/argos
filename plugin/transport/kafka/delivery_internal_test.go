package kafkatransport

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaDeadLetterFailureLeavesDeliveryUnsettled(t *testing.T) {
	t.Parallel()
	// Nothing listens on this address: produce cannot succeed before ctx expires.
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	d := &kafkaDelivery{cl: cl, rec: &kgo.Record{Topic: "orders", Value: []byte("v")}, dlqTopic: "orders.dlq"}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	err = d.DeadLetter(ctx, stderrors.New("boom"))
	if err == nil {
		t.Fatal("expected DeadLetter to fail")
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error, got %T", err)
	}
	d.mu.Lock()
	done, produced := d.done, d.produced
	d.mu.Unlock()
	if done || produced {
		t.Fatalf("failed DeadLetter must leave delivery unsettled, done=%v produced=%v", done, produced)
	}
}

func TestKafkaDeadLetterWithoutDLQTopicFails(t *testing.T) {
	t.Parallel()
	d := &kafkaDelivery{rec: &kgo.Record{Topic: "orders"}}
	if err := d.DeadLetter(t.Context(), nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition, got %v", err)
	}
	if d.done {
		t.Fatal("delivery must not be marked settled after a failed DeadLetter")
	}
}

func TestKafkaClientCloseFlushBoundedByContext(t *testing.T) {
	t.Parallel()
	// Unreachable broker: buffered records can never be flushed.
	ct, err := NewClientTransport(WithBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	ct.mu.Lock()
	cl := ct.cl
	ct.mu.Unlock()
	cl.Produce(context.Background(), &kgo.Record{Topic: "orders", Value: []byte("buffered")}, nil)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	closed := make(chan struct{})
	go func() {
		_ = ct.Close(ctx)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("ClientTransport.Close blocked on Flush past its context deadline")
	}
}

func TestKafkaBoundedFlushHonorsCancellation(t *testing.T) {
	t.Parallel()
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	cl.Produce(context.Background(), &kgo.Record{Topic: "orders", Value: []byte("buffered")}, nil)
	// A cancelled parent without deadline must still return (via ctx) rather than block.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := boundedFlush(ctx, cl); err == nil {
		t.Fatal("expected flush of an unreachable broker to fail once the context is done")
	}
}

func TestKafkaNackNoRequeueSettlesWatermarkAndHeadMaxSendClose(t *testing.T) {
	t.Parallel()

	// 1. Nack(Requeue: false) without DLQ settles record in watermarkTracker so later offsets advance!
	var committed []int64
	tr := newWatermarkTracker(func(_ context.Context, rec *kgo.Record) error {
		committed = append(committed, rec.Offset)
		return nil
	})
	rec0 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 0}
	rec1 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}
	tr.track(rec0)
	tr.track(rec1)

	d0 := &kafkaDelivery{tracker: tr, rec: rec0, hasGroup: true}
	d1 := &kafkaDelivery{tracker: tr, rec: rec1, hasGroup: true}

	// Ack offset 1 first (buffered behind offset 0), then Nack(Requeue: false) offset 0 -> must commit offset 1!
	if err := d1.Ack(t.Context()); err != nil {
		t.Fatalf("d1.Ack: %v", err)
	}
	if len(committed) != 0 {
		t.Fatalf("expected no commit while offset 0 pending, got %v", committed)
	}
	if err := d0.Nack(t.Context(), message.NackOptions{Requeue: false}); err != nil {
		t.Fatalf("d0.Nack(Requeue: false): %v", err)
	}
	if !d0.done || len(committed) != 1 || committed[0] != 1 {
		t.Fatalf("expected Nack(Requeue: false) to settle offset 0 and advance watermark to 1, done=%v committed=%v", d0.done, committed)
	}

	// 2. kafkaPacketStream WriteHead preserves inbound Scheme/Path and WritePacket enforces maxSend.
	ps := &kafkaPacketStream{
		ctx:     t.Context(),
		topic:   "orders",
		maxSend: 16,
		head:    transport.StreamHead{Scheme: "kafka", Path: "orders"},
	}
	_ = ps.WriteHead(t.Context(), transport.StreamHead{Attrs: map[string]string{"x": "1"}})
	if h := ps.Head(); h.Scheme != "kafka" || h.Path != "orders" {
		t.Fatalf("WriteHead clobbered inbound Head: %+v", h)
	}
	if err := ps.WritePacket(t.Context(), &transport.Packet{Payload: make([]byte, 32)}); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on >16B WritePacket, got %v", err)
	}

	// 3. Standalone ServerTransport.Close closes owned *kgo.Client immediately.
	st, err := NewServerTransport(WithBrokers("127.0.0.1:1"), WithTopic("orders"), WithMaxSendMsgSize(16))
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer closeCancel()
	if err := st.Close(closeCtx); err != nil {
		t.Fatalf("standalone st.Close: %v", err)
	}
	st.mu.Lock()
	clLeft := st.cl
	st.mu.Unlock()
	if clLeft != nil {
		t.Fatal("expected standalone ServerTransport.Close to close and clear owned kgo.Client")
	}
}

func TestWatermarkTrackerMaxPendingBackpressure(t *testing.T) {
	t.Parallel()

	tr := newWatermarkTrackerWithLimit(2, func(context.Context, *kgo.Record) error {
		return nil
	})
	rec0 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 0}
	rec1 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}
	rec2 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 2}

	if !tr.waitAndTrack(t.Context(), rec0) || !tr.waitAndTrack(t.Context(), rec1) {
		t.Fatal("expected first two records within maxPending=2 to be tracked immediately")
	}

	// Third record must block until offset 0 settles (and honor context cancellation if unsettled).
	shortCtx, shortCancel := context.WithCancel(t.Context())
	shortCancel()
	if tr.waitAndTrack(shortCtx, rec2) {
		t.Fatal("expected waitAndTrack to block and return false when ctx is canceled at maxPending=2")
	}

	entered := make(chan struct{})
	admitted := make(chan bool, 1)
	go func() {
		close(entered)
		admitted <- tr.waitAndTrack(t.Context(), rec2)
	}()
	<-entered

	// Settling offset 0 advances the watermark and unblocks rec2 immediately!
	if err := tr.settle(t.Context(), rec0); err != nil {
		t.Fatalf("settle rec0: %v", err)
	}
	select {
	case ok := <-admitted:
		if !ok {
			t.Fatal("expected rec2 waitAndTrack to succeed once watermark advanced")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waitAndTrack remained blocked after watermark advanced")
	}
}
