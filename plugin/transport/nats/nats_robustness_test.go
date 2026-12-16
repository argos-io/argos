package natstransport_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
	natstransport "github.com/argos-io/argos/plugin/transport/nats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// serveCollect runs ServePackets and forwards every received packet to the returned channel.
func serveCollect(t *testing.T, ctx context.Context, st *natstransport.ServerTransport, ack bool) (<-chan *transport.Packet, <-chan error) {
	t.Helper()
	got := make(chan *transport.Packet, 16)
	done := make(chan error, 1)
	go func() {
		done <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					return
				}
				if ack && pkt.Delivery != nil {
					_ = pkt.Delivery.Ack(sCtx)
				}
				got <- pkt
			}
		})
	}()
	return got, done
}

func TestNATSCoreOversizedMessageDoesNotStopConsumption(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "poison.core"
	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithMaxRecvMsgSize(16),
		natstransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	defer st.Stop(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, done := serveCollect(t, ctx, st, true)

	pub, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	defer pub.Close()
	// The subscription is registered asynchronously; publish until the small message arrives.
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		_ = pub.Publish(subject, []byte(strings.Repeat("x", 64)))
		_ = pub.Publish(subject, []byte("ok"))
		_ = pub.Flush()
		select {
		case pkt := <-got:
			if string(pkt.Payload) != "ok" {
				t.Fatalf("oversized message must be dropped, got payload %q", pkt.Payload)
			}
			cancel()
			<-done
			return
		case <-tick.C:
		case <-deadline:
			t.Fatal("consumption stopped after oversized message")
		}
	}
}

func TestNATSJetStreamOversizedMessageTerminatedAndConsumptionContinues(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "poison.js"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	pub, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	defer pub.Close()
	js, err := jetstream.New(pub)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "POISON", Subjects: []string{subject}}); err != nil {
		t.Fatalf("CreateOrUpdateStream: %v", err)
	}
	if _, err := js.Publish(ctx, subject, []byte(strings.Repeat("x", 64))); err != nil {
		t.Fatalf("publish oversized: %v", err)
	}
	if _, err := js.Publish(ctx, subject, []byte("ok-1")); err != nil {
		t.Fatalf("publish ok-1: %v", err)
	}

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithJetStream("POISON", "poison-worker"),
		natstransport.WithMaxRecvMsgSize(16),
		natstransport.WithAckWait(time.Second),
		natstransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	defer st.Stop(context.Background())
	got, done := serveCollect(t, ctx, st, true)

	recv := func(want string) {
		t.Helper()
		select {
		case pkt := <-got:
			if string(pkt.Payload) != want {
				t.Fatalf("got payload %q, want %q", pkt.Payload, want)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %q: consumption stopped", want)
		}
	}
	recv("ok-1")
	if _, err := js.Publish(ctx, subject, []byte("ok-2")); err != nil {
		t.Fatalf("publish ok-2: %v", err)
	}
	recv("ok-2")

	// The oversized message was terminated: nothing is pending or awaiting redelivery.
	cons, err := js.Consumer(ctx, "POISON", "poison-worker")
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	waitUntil := time.Now().Add(5 * time.Second)
	for {
		info, err := cons.Info(ctx)
		if err != nil {
			t.Fatalf("Consumer.Info: %v", err)
		}
		if info.NumAckPending == 0 && info.NumPending == 0 {
			break
		}
		if time.Now().After(waitUntil) {
			t.Fatalf("expected no pending messages, got ack_pending=%d pending=%d", info.NumAckPending, info.NumPending)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

func TestNATSCoreNackRedeliveryBoundedThenDeadLettered(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "redeliver.core"
	dlqSubject := "redeliver.core.dlq"
	ct, err := natstransport.NewClientTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithDLQSubject(dlqSubject),
		natstransport.WithMaxRedeliveries(2),
	)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	defer ct.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	sub, err := ct.Subscribe(ctx, subject, "")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	dlq, err := ct.Subscribe(ctx, dlqSubject, "")
	if err != nil {
		t.Fatalf("Subscribe DLQ: %v", err)
	}
	defer dlq.Close()

	pub, err := ct.OpenPacketStream(ctx, transport.Target{}, transport.StreamHead{Path: subject})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer pub.Close()
	if err := pub.WritePacket(ctx, &transport.Packet{Payload: []byte("job")}); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}

	// Original delivery + 2 bounded redeliveries carrying increasing counts.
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
		t.Fatalf("expected message on DLQ after redelivery limit: %v", err)
	}
	if string(dead.Payload) != "job" || dead.Headers.Get("argos-dlq-reason") == "" {
		t.Fatalf("unexpected DLQ message payload=%q headers=%v", dead.Payload, dead.Headers)
	}
	shortCtx, shortCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer shortCancel()
	if pkt, err := sub.ReadPacket(shortCtx); err == nil {
		t.Fatalf("message redelivered beyond limit: %+v", pkt)
	}
}

func TestNATSJetStreamPublishWithoutStreamFails(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	ct, err := natstransport.NewClientTransport(
		natstransport.WithURL(url),
		natstransport.WithJetStream("", ""),
	)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	defer ct.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	pub, err := ct.OpenPacketStream(ctx, transport.Target{}, transport.StreamHead{Path: "no.stream.here"})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer pub.Close()
	err = pub.WritePacket(ctx, &transport.Packet{Payload: []byte("durable?")})
	if err == nil {
		t.Fatal("expected JetStream publish without a matching stream to fail instead of silently using core NATS")
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error, got %T", err)
	}
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition, got %v", err)
	}
}

func TestNATSJetStreamRedeliveryLimitDeadLetters(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "redeliver.js"
	dlqSubject := "dlq.redeliver.js" // outside the stream's subjects
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	obs, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	defer obs.Close()
	dlqCh := make(chan *nats.Msg, 4)
	if _, err := obs.ChanSubscribe(dlqSubject, dlqCh); err != nil {
		t.Fatalf("subscribe DLQ: %v", err)
	}
	if err := obs.Flush(); err != nil {
		t.Fatal(err)
	}

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithJetStream("REDELIVER", "redeliver-worker"),
		natstransport.WithDLQSubject(dlqSubject),
		natstransport.WithMaxRedeliveries(2),
		natstransport.WithAckWait(5*time.Second),
		natstransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	defer st.Stop(context.Background())

	deliveries := make(chan string, 8)
	done := make(chan error, 1)
	go func() {
		done <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					return
				}
				deliveries <- string(pkt.Payload)
				_ = pkt.Delivery.Nack(sCtx, message.NackOptions{Requeue: true})
			}
		})
	}()

	js, err := jetstream.New(obs)
	if err != nil {
		t.Fatal(err)
	}
	// ServePackets creates the stream; publish once it exists.
	for {
		if _, err := js.Publish(ctx, subject, []byte("job")); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("stream never became available")
		case <-time.After(20 * time.Millisecond):
		}
	}

	select {
	case m := <-dlqCh:
		if string(m.Data) != "job" || m.Header.Get("argos-dlq-reason") == "" {
			t.Fatalf("unexpected DLQ message %q headers=%v", m.Data, m.Header)
		}
	case <-ctx.Done():
		t.Fatal("message was not dead-lettered after the redelivery limit")
	}
	// Original delivery + 2 redeliveries were dispatched to the handler.
	if n := len(deliveries); n != 3 {
		t.Fatalf("handler saw %d deliveries, want 3", n)
	}
	cancel()
	<-done
}

func TestNATSJetStreamOversizedMessageDeadLettered(t *testing.T) {
	t.Parallel()
	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	subject := "poison.dlq.js"
	dlqSubject := "dlq.poison.js"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	pub, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	defer pub.Close()
	dlqCh := make(chan *nats.Msg, 4)
	if _, err := pub.ChanSubscribe(dlqSubject, dlqCh); err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "POISONDLQ", Subjects: []string{subject}}); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("x", 64)
	if _, err := js.Publish(ctx, subject, []byte(big)); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, subject, []byte("ok")); err != nil {
		t.Fatal(err)
	}

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject(subject),
		natstransport.WithJetStream("POISONDLQ", "poison-dlq-worker"),
		natstransport.WithDLQSubject(dlqSubject),
		natstransport.WithMaxRecvMsgSize(16),
		natstransport.WithLogger(discardLogger),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Stop(context.Background())
	got, done := serveCollect(t, ctx, st, true)

	select {
	case pkt := <-got:
		if string(pkt.Payload) != "ok" {
			t.Fatalf("got %q, want ok", pkt.Payload)
		}
	case <-ctx.Done():
		t.Fatal("consumption stopped after oversized message")
	}
	select {
	case m := <-dlqCh:
		if string(m.Data) != big || !strings.Contains(m.Header.Get("argos-dlq-reason"), "exceeds limit") {
			t.Fatalf("unexpected DLQ message len=%d headers=%v", len(m.Data), m.Header)
		}
	case <-ctx.Done():
		t.Fatal("oversized message was not dead-lettered")
	}
	cancel()
	<-done
}
