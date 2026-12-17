package natstransport_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	natstransport "github.com/argos-io/argos/plugin/transport/nats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestNATSJetStreamValidatesExistingStreamWithoutOverwriting(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	// Pre-create stream with custom retention/MaxMsgs and wildcard subject "orders.>".
	const streamName = "EXISTING_ORDERS"
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{"orders.>"},
		MaxMsgs:  42,
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}

	// 1. Subscribing to covered subject "orders.created" succeeds WITHOUT overwriting stream config!
	stOK, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("orders.created"),
		natstransport.WithJetStream(streamName, "worker-ok"),
	)
	if err != nil {
		t.Fatalf("NewServerTransport: %v", err)
	}
	ctx1, cancel1 := context.WithCancel(t.Context())
	done1 := make(chan error, 1)
	go func() {
		done1 <- stOK.ServePackets(ctx1, func(_ context.Context, _ transport.PacketStream) {
			cancel1()
		})
	}()
	if err := <-done1; err != nil {
		t.Fatalf("covered subject ServePackets failed: %v", err)
	}
	_ = stOK.Stop(context.Background())

	info, err := js.Stream(t.Context(), streamName)
	if err != nil {
		t.Fatal(err)
	}
	cfg := info.CachedInfo().Config
	if cfg.MaxMsgs != 42 || len(cfg.Subjects) != 1 || cfg.Subjects[0] != "orders.>" {
		t.Fatalf("existing stream config was overwritten: %+v", cfg)
	}

	// 2. Subscribing to UNCOVERED subject "payments.created" without WithStreamUpdate(true)
	// fails with CodeFailedPrecondition and leaves stream untouched.
	stMismatch, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("payments.created"),
		natstransport.WithJetStream(streamName, "worker-bad"),
	)
	if err != nil {
		t.Fatalf("NewServerTransport mismatch: %v", err)
	}
	defer stMismatch.Stop(context.Background())
	err = stMismatch.ServePackets(t.Context(), func(context.Context, transport.PacketStream) {})
	if errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition for uncovered existing stream, got %v", err)
	}
	if errors.From(err).Remediation == "" {
		t.Fatal("expected Remediation on stream mismatch error")
	}

	// 3. Opt-in WithStreamUpdate(true) appends subject while preserving existing subjects & MaxMsgs.
	stUpdate, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("payments.created"),
		natstransport.WithJetStream(streamName, "worker-update"),
		natstransport.WithStreamUpdate(true),
	)
	if err != nil {
		t.Fatalf("NewServerTransport update: %v", err)
	}
	ctx3, cancel3 := context.WithCancel(t.Context())
	done3 := make(chan error, 1)
	go func() {
		done3 <- stUpdate.ServePackets(ctx3, func(_ context.Context, _ transport.PacketStream) {
			cancel3()
		})
	}()
	if err := <-done3; err != nil {
		t.Fatalf("WithStreamUpdate(true) ServePackets failed: %v", err)
	}
	_ = stUpdate.Stop(context.Background())

	info, err = js.Stream(t.Context(), streamName)
	if err != nil {
		t.Fatal(err)
	}
	cfg = info.CachedInfo().Config
	if cfg.MaxMsgs != 42 || len(cfg.Subjects) != 2 {
		t.Fatalf("WithStreamUpdate(true) should preserve MaxMsgs=42 and merge subjects, got %+v", cfg)
	}
}

func TestNATSServerDropsDisallowedReplyToAndAllowsInbox(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	forbiddenSub, err := nc.SubscribeSync("admin.secret")
	if err != nil {
		t.Fatal(err)
	}
	defer forbiddenSub.Unsubscribe()
	inboxSubj := nats.NewInbox() // _INBOX.<random>
	inboxSub, err := nc.SubscribeSync(inboxSubj)
	if err != nil {
		t.Fatal(err)
	}
	defer inboxSub.Unsubscribe()
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	st, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("svc.req"),
		natstransport.WithLogger(logger),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Stop(context.Background())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- st.ServePackets(ctx, func(sctx context.Context, ps transport.PacketStream) {
			close(ready)
			for {
				pkt, err := ps.ReadPacket(sctx)
				if err != nil {
					return
				}
				_ = ps.WritePacket(sctx, &transport.Packet{
					Attrs:   map[string]string{"mq.reply_to": pkt.Attrs["mq.reply_to"]},
					Payload: []byte("pong"),
				})
			}
		})
	}()
	<-ready

	// 1. Disallowed reply_to ("admin.secret") -> dropped with warning, never published!
	if err := nc.PublishRequest("svc.req", "admin.secret", []byte("ping1")); err != nil {
		t.Fatal(err)
	}
	// 2. Default-allowed _INBOX.* reply_to -> delivered!
	if err := nc.PublishRequest("svc.req", inboxSubj, []byte("ping2")); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	msg, err := inboxSub.NextMsg(3 * time.Second)
	if err != nil || string(msg.Data) != "pong" {
		t.Fatalf("expected _INBOX reply 'pong', got msg=%v err=%v", msg, err)
	}
	if bad, err := forbiddenSub.NextMsg(150 * time.Millisecond); err == nil {
		t.Fatalf("disallowed reply_to unexpectedly published: %q", string(bad.Data))
	}
	if !strings.Contains(logBuf.String(), "disallowed reply_to") {
		t.Fatalf("expected warning log for disallowed reply_to, got %q", logBuf.String())
	}

	cancel()
	<-done
}

func TestNATSMaxSendReplyMaxRecvHeadAndStandaloneClose(t *testing.T) {
	t.Parallel()

	url, stopServer := startEmbeddedNATSServer(t)
	defer stopServer()

	// 1. Standalone ServerTransport.Close closes owned *nats.Conn (Ready fails afterwards).
	standalone, err := natstransport.NewServerTransport(
		natstransport.WithURL(url),
		natstransport.WithSubject("standalone.subj"),
	)
	if err != nil {
		t.Fatalf("NewServerTransport standalone: %v", err)
	}
	if err := standalone.Ready(t.Context()); err != nil {
		t.Fatalf("Ready before Close: %v", err)
	}
	if err := standalone.Close(context.Background()); err != nil {
		t.Fatalf("standalone.Close: %v", err)
	}
	if err := standalone.Ready(t.Context()); err == nil {
		t.Fatal("expected Ready to fail after standalone ServerTransport.Close closed owned connection")
	}

	// 2. WithMaxSendMsgSize enforced on client/server & OpenPacketStream enforces MaxRecvMsgSize on replies,
	// and WriteHead never clobbers inbound Head.Scheme / Head.Path.
	ct, err := natstransport.NewClientTransport(
		natstransport.WithURL(url),
		natstransport.WithMaxRecvMsgSize(16),
		natstransport.WithMaxSendMsgSize(24),
	)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	defer ct.Close(context.Background())

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	replySubj := nats.NewInbox()
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: "req.subj"}, transport.StreamHead{
		Path:  "req.subj",
		Attrs: map[string]string{"mq.reply_to": replySubj},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer ps.Close()

	// WriteHead must not clobber Scheme/Path.
	_ = ps.WriteHead(ctx, transport.StreamHead{
		Attrs: map[string]string{"custom": "1"},
	})
	if h := ps.Head(); h.Scheme != "nats" || h.Path != "req.subj" {
		t.Fatalf("WriteHead clobbered inbound Head: %+v", h)
	}

	// Oversized WritePacket (> 24 bytes) fails with CodeResourceExhausted.
	err = ps.WritePacket(ctx, &transport.Packet{Payload: []byte(strings.Repeat("x", 32))})
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on >24B WritePacket, got %v", err)
	}

	// Oversized reply (> 16 bytes) on OpenPacketStream reply subscription is dropped; valid reply arrives.
	rawNC, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer rawNC.Close()
	if err := rawNC.Publish(replySubj, []byte(strings.Repeat("y", 64))); err != nil {
		t.Fatal(err)
	}
	if err := rawNC.Publish(replySubj, []byte("small-ok")); err != nil {
		t.Fatal(err)
	}
	_ = rawNC.Flush()

	got, err := ps.ReadPacket(ctx)
	if err != nil {
		t.Fatalf("ReadPacket reply: %v", err)
	}
	if string(got.Payload) != "small-ok" {
		t.Fatalf("expected oversized reply dropped and 'small-ok' delivered, got %q", got.Payload)
	}
}
