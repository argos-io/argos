package natstransport_test

import (
	"context"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	natstransport "github.com/argos-io/argos/plugin/transport/nats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestNATSClientSetsNativeMsgReply(t *testing.T) {
	t.Parallel()
	url, stop := startEmbeddedNATSServer(t)
	defer stop()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	sub, err := nc.SubscribeSync("req.native")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	_ = nc.Flush()

	ct, err := natstransport.NewClientTransport(natstransport.WithURL(url))
	if err != nil {
		t.Fatal(err)
	}
	defer ct.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: "req.native"}, transport.StreamHead{Path: "req.native"})
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	if err := ps.WritePacket(ctx, &transport.Packet{
		Attrs:   map[string]string{"mq.reply_to": "_INBOX.test1"},
		Payload: []byte("hello"),
	}); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.NextMsg(3 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Reply != "_INBOX.test1" {
		t.Fatalf("expected native msg.Reply=_INBOX.test1, got %q", msg.Reply)
	}
}

func TestNATSJetStreamConsumerFilterSubjectValidation(t *testing.T) {
	t.Parallel()
	url, stop := startEmbeddedNATSServer(t)
	defer stop()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "WAVE2B", Subjects: []string{"ev.>"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateOrUpdateConsumer(ctx, "WAVE2B", jetstream.ConsumerConfig{
		Durable:       "ops-worker",
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "ev.alpha",
	}); err != nil {
		t.Fatal(err)
	}

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("ev.beta"),
		natstransport.WithJetStream("WAVE2B", "ops-worker"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Stop(context.Background())

	err = st.ServePackets(ctx, func(context.Context, transport.PacketStream) {})
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition on mismatched durable filter_subject, got %v", err)
	}
}
