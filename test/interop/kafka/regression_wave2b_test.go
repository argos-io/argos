package kafkatransport_test

import (
	"context"
	"testing"
	"time"

	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/transport"
	kafkatransport "github.com/argos-io/argos/plugin/transport/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaSharedReplyConsumerAtEndAndCorrIDDemux(t *testing.T) {
	t.Parallel()

	brokers, stopCluster := startKfakeCluster(t, "wave2b.req", "wave2b.reply")
	defer stopCluster()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Seed a stale reply BEFORE opening any reply streams; AtEnd must ignore it.
	prod, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	if err := prod.ProduceSync(ctx, &kgo.Record{
		Topic:   "wave2b.reply",
		Value:   []byte("stale"),
		Headers: []kgo.RecordHeader{{Key: peer.HeaderCorrelationID, Value: []byte("c1")}},
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	ct, err := kafkatransport.NewClientTransport(kafkatransport.WithBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer ct.Close(context.Background())

	s1, err := ct.OpenPacketStream(ctx, transport.Target{Address: "wave2b.req"}, transport.StreamHead{
		Path:    "wave2b.req",
		Headers: message.Metadata{peer.HeaderCorrelationID: []string{"c1"}},
		Attrs:   map[string]string{"mq.reply_to": "wave2b.reply"},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream s1: %v", err)
	}
	defer s1.Close()

	s2, err := ct.OpenPacketStream(ctx, transport.Target{Address: "wave2b.req"}, transport.StreamHead{
		Path:    "wave2b.req",
		Headers: message.Metadata{"ce-correlationid": []string{"c2"}},
		Attrs:   map[string]string{"mq.reply_to": "wave2b.reply"},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream s2: %v", err)
	}
	defer s2.Close()

	// Produce replies out of order: c2 first, then c1.
	for _, item := range []struct {
		key, val, hdr string
	}{
		{peer.HeaderCorrelationID, "reply-2", "c2"},
		{"ce-correlationid", "reply-1", "c1"},
	} {
		if err := prod.ProduceSync(ctx, &kgo.Record{
			Topic:   "wave2b.reply",
			Value:   []byte(item.val),
			Headers: []kgo.RecordHeader{{Key: item.key, Value: []byte(item.hdr)}},
		}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	p1, err := s1.ReadPacket(ctx)
	if err != nil || string(p1.Payload) != "reply-1" {
		t.Fatalf("s1 expected reply-1 (ignoring stale), got pkt=%v err=%v", p1, err)
	}
	p2, err := s2.ReadPacket(ctx)
	if err != nil || string(p2.Payload) != "reply-2" {
		t.Fatalf("s2 expected reply-2, got pkt=%v err=%v", p2, err)
	}
}
