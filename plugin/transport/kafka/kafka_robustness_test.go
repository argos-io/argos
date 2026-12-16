package kafkatransport_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	kafkatransport "github.com/argos-io/argos/plugin/transport/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func produceRaw(t *testing.T, ctx context.Context, brokers []string, topic string, values ...string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	for _, v := range values {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(v)}).FirstErr(); err != nil {
			t.Fatalf("ProduceSync: %v", err)
		}
	}
}

func TestKafkaServerOversizedRecordSkippedConsumptionContinues(t *testing.T) {
	t.Parallel()
	topic := "poison.kafka"
	brokers, stopCluster := startKfakeCluster(t, topic)
	defer stopCluster()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	produceRaw(t, ctx, brokers, topic, strings.Repeat("x", 64), "ok-1")

	st, err := kafkatransport.NewServerTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(topic),
		kafkatransport.WithGroup("poison-group"),
		kafkatransport.WithMaxRecvMsgSize(16),
		kafkatransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	got := make(chan string, 4)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					return
				}
				_ = pkt.Delivery.Ack(sCtx)
				got <- string(pkt.Payload)
			}
		})
	}()
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = st.Stop(stopCtx)
		cancel()
		<-serveDone
	}()

	for _, want := range []string{"ok-1", "ok-2"} {
		if want == "ok-2" {
			produceRaw(t, ctx, brokers, topic, "ok-2")
		}
		select {
		case v := <-got:
			if v != want {
				t.Fatalf("got %q, want %q (oversized record must be skipped)", v, want)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %q: consumption stopped after oversized record", want)
		}
	}
}

func TestKafkaNackRedeliveryBoundedThenDeadLettered(t *testing.T) {
	t.Parallel()
	topic := "redeliver.kafka"
	dlqTopic := topic + ".dlq"
	brokers, stopCluster := startKfakeCluster(t, topic, dlqTopic)
	defer stopCluster()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ct, err := kafkatransport.NewClientTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(topic),
		kafkatransport.WithDLQTopic(dlqTopic),
		kafkatransport.WithMaxRedeliveries(2),
	)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	defer ct.Close(context.Background())

	sub, err := ct.Subscribe(ctx, topic, "redeliver-group")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	dlq, err := ct.Subscribe(ctx, dlqTopic, "")
	if err != nil {
		t.Fatalf("Subscribe DLQ: %v", err)
	}
	defer dlq.Close()
	produceRaw(t, ctx, brokers, topic, "job")

	for i, want := range []string{"", "1", "2"} {
		pkt, err := sub.ReadPacket(ctx)
		if err != nil {
			t.Fatalf("ReadPacket[%d]: %v", i, err)
		}
		if got := pkt.Headers.Get("argos-redelivery-count"); got != want {
			t.Fatalf("delivery %d redelivery count = %q, want %q", i, got, want)
		}
		if err := pkt.Delivery.Nack(ctx, message.NackOptions{Requeue: true}); err != nil {
			t.Fatalf("Nack[%d]: %v", i, err)
		}
	}
	dead, err := dlq.ReadPacket(ctx)
	if err != nil {
		t.Fatalf("expected record on DLQ after redelivery limit: %v", err)
	}
	if string(dead.Payload) != "job" || dead.Headers.Get("argos-dlq-reason") == "" {
		t.Fatalf("unexpected DLQ record payload=%q headers=%v", dead.Payload, dead.Headers)
	}
	shortCtx, shortCancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer shortCancel()
	if pkt, err := sub.ReadPacket(shortCtx); err == nil {
		t.Fatalf("record redelivered beyond limit: %+v", pkt)
	}
}

// fetchHook counts fetch batches; only consumer clients fetch, so a hit proves
// the Subscribe client was built with the transport's ClientOpts.
type fetchHook struct{ batches atomic.Int32 }

func (h *fetchHook) OnFetchBatchRead(kgo.BrokerMetadata, string, int32, kgo.FetchBatchMetrics) {
	h.batches.Add(1)
}

func TestKafkaSubscribeAppliesClientOpts(t *testing.T) {
	t.Parallel()
	topic := "clientopts.kafka"
	brokers, stopCluster := startKfakeCluster(t, topic)
	defer stopCluster()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	hook := &fetchHook{}
	ct, err := kafkatransport.NewClientTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithKafkaOpts(kgo.WithHooks(hook)),
	)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	defer ct.Close(context.Background())
	sub, err := ct.Subscribe(ctx, topic, "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	produceRaw(t, ctx, brokers, topic, "hello")
	if _, err := sub.ReadPacket(ctx); err != nil {
		t.Fatalf("ReadPacket: %v", err)
	}
	if hook.batches.Load() == 0 {
		t.Fatal("Subscribe client ignored WithKafkaOpts (fetch hook never invoked)")
	}
}

func TestKafkaServerStopBoundedByContext(t *testing.T) {
	t.Parallel()
	topic := "stop.kafka"
	brokers, stopCluster := startKfakeCluster(t, topic)
	defer stopCluster()

	st, err := kafkatransport.NewServerTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(topic),
		kafkatransport.WithGroup("stop-group"),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{})
	go func() {
		_ = st.ServePackets(context.Background(), func(context.Context, transport.PacketStream) {
			close(entered)
			<-release // handler never finishes on its own
		})
	}()
	<-entered
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stopCancel()
	start := time.Now()
	_ = st.Stop(stopCtx)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Stop not bounded by its context: took %v", elapsed)
	}
}

func TestKafkaServerOversizedRecordDeadLettered(t *testing.T) {
	t.Parallel()
	topic := "poison.dlq.kafka"
	dlqTopic := topic + ".dlq"
	brokers, stopCluster := startKfakeCluster(t, topic, dlqTopic)
	defer stopCluster()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	big := strings.Repeat("x", 64)
	produceRaw(t, ctx, brokers, topic, big, "ok")

	st, err := kafkatransport.NewServerTransport(
		kafkatransport.WithBrokers(brokers...),
		kafkatransport.WithTopic(topic),
		kafkatransport.WithGroup("poison-dlq-group"),
		kafkatransport.WithDLQTopic(dlqTopic),
		kafkatransport.WithMaxRecvMsgSize(16),
		kafkatransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	got := make(chan string, 4)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					return
				}
				_ = pkt.Delivery.Ack(sCtx)
				got <- string(pkt.Payload)
			}
		})
	}()
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = st.Stop(stopCtx)
		cancel()
		<-serveDone
	}()

	select {
	case v := <-got:
		if v != "ok" {
			t.Fatalf("got %q, want ok", v)
		}
	case <-ctx.Done():
		t.Fatal("consumption stopped after oversized record")
	}

	dlqCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlqTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer dlqCl.Close()
	for {
		fetches := dlqCl.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			t.Fatal("oversized record was not dead-lettered")
		}
		var rec *kgo.Record
		fetches.EachRecord(func(r *kgo.Record) { rec = r })
		if rec == nil {
			continue
		}
		if string(rec.Value) != big {
			t.Fatalf("unexpected DLQ record len=%d", len(rec.Value))
		}
		reason := ""
		for _, h := range rec.Headers {
			if h.Key == "argos-dlq-reason" {
				reason = string(h.Value)
			}
		}
		if !strings.Contains(reason, "exceeds limit") {
			t.Fatalf("DLQ reason header = %q", reason)
		}
		return
	}
}
