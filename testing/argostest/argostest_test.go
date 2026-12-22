package argostest_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/testing/argostest"
)

func TestMemPipeConformance(t *testing.T) {
	t.Parallel()

	argostest.VerifyByteTransport(t, func(t *testing.T) (transport.ServerTransport, transport.ClientTransport, transport.Target, func()) {
		mp := argostest.NewMemPipeTransport()
		return mp, mp, transport.Target{Address: mp.Addr()}, func() {
			_ = mp.Close(context.Background())
		}
	})
}

func TestMemBusConformanceAndDeliverySemantics(t *testing.T) {
	t.Parallel()

	argostest.VerifyPacketTransport(t, func(t *testing.T) (transport.PacketStream, transport.PacketStream, func()) {
		broker := argostest.NewMemBusBroker()
		ctx, cancel := context.WithCancel(t.Context())
		sub := broker.Subscribe(ctx, "orders.created", "workers")
		pub, err := broker.OpenPacketStream(ctx, transport.Target{Address: "orders.created"}, transport.StreamHead{Path: "orders.created"})
		if err != nil {
			t.Fatalf("OpenPacketStream failed: %v", err)
		}
		return sub, pub, func() {
			cancel()
			_ = broker.Close(context.Background())
		}
	})

	// Explicit Nack(requeue) + DeadLetter verification.
	broker := argostest.NewMemBusBroker()
	defer broker.Close(context.Background())

	sub := broker.Subscribe(t.Context(), "events", "g1")
	if err := broker.Publish(t.Context(), "events", &transport.Packet{Payload: []byte("evt-payload")}); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	pkt1, err := sub.ReadPacket(t.Context())
	if err != nil {
		t.Fatalf("ReadPacket 1 failed: %v", err)
	}
	if err := pkt1.Delivery.Nack(t.Context(), message.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("Nack(requeue) failed: %v", err)
	}

	pkt2, err := sub.ReadPacket(t.Context())
	if err != nil {
		t.Fatalf("ReadPacket 2 (requeued) failed: %v", err)
	}
	if err := pkt2.Delivery.DeadLetter(t.Context(), errors.New(errors.CodeInvalidArgument, "poison pill")); err != nil {
		t.Fatalf("DeadLetter failed: %v", err)
	}
	if dlq := broker.DeadLetters(); len(dlq) != 1 || string(dlq[0].Packet.Payload) != "evt-payload" {
		t.Fatalf("unexpected DLQ contents: %+v", dlq)
	}
	if broker.NackedCount() != 1 {
		t.Fatalf("expected NackedCount=1, got %d", broker.NackedCount())
	}
}

func TestEnvelope5Conformance(t *testing.T) {
	t.Parallel()
	argostest.VerifyFramer(t, envelope5.Framer{}, []byte{}, []byte("small"), bytes.Repeat([]byte("z"), 4096))
}

func TestRecordReplayWithRedactionAndFaultInjection(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	rec := argostest.NewRecordInterceptor(&logBuf, nil, map[string][]string{
		"auth.Service/Login": {"password"},
	})
	fault := argostest.NewFaultInterceptor(argostest.FaultRule{
		Service:   "auth.Service",
		Method:    "Login",
		FailFirst: 1,
		Err:       errors.New(errors.CodeUnavailable, "transient").WithRetryable(true),
	})

	biz := func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{
			Service: req.Service,
			Method:  req.Method,
			Body:    map[string]any{"token": "jwt-ok", "status": "ok"},
		}, nil
	}
	chain := rec.WrapUnary(fault.WrapUnary(biz))

	reqEnv := &message.Envelope{
		Service: "auth.Service",
		Method:  "Login",
		Pattern: message.PatternUnary,
		Meta:    message.Metadata{"authorization": []string{"Bearer top-secret"}},
		Body:    map[string]any{"user": "alice", "password": "hunter2"},
	}

	// First call hits FaultInterceptor.
	if _, err := chain(t.Context(), reqEnv); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("expected injected CodeUnavailable, got %v", err)
	}
	// Second call succeeds.
	if _, err := chain(t.Context(), reqEnv); err != nil {
		t.Fatalf("expected second call to succeed, got %v", err)
	}

	recorded := logBuf.String()
	if strings.Contains(recorded, "hunter2") || strings.Contains(recorded, "Bearer top-secret") || strings.Contains(recorded, "jwt-ok") {
		t.Fatalf("sensitive data leaked in recording: %s", recorded)
	}

	entries, err := argostest.LoadRecordings(strings.NewReader(recorded))
	if err != nil || len(entries) != 2 {
		t.Fatalf("LoadRecordings got %d entries err=%v", len(entries), err)
	}

	replayer := argostest.ReplayHandler(entries)
	if _, err := replayer(t.Context(), reqEnv); errors.CodeOf(err) != errors.CodeUnavailable {
		t.Fatalf("replay call 1 expected CodeUnavailable, got %v", err)
	}
	resp2, err := replayer(t.Context(), reqEnv)
	if err != nil {
		t.Fatalf("replay call 2 err=%v", err)
	}
	body2 := resp2.Body.(map[string]any)
	if body2["token"] != "***REDACTED***" || body2["status"] != "ok" {
		t.Fatalf("replay call 2 mismatch: %+v", body2)
	}
}

func TestFaultDelayWithSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fault := argostest.NewFaultInterceptor(argostest.FaultRule{
			Delay: 2 * time.Second,
		})
		h := fault.WrapUnary(func(_ context.Context, req *message.Envelope) (*message.Envelope, error) {
			return req, nil
		})
		start := time.Now()
		_, err := h(t.Context(), &message.Envelope{Service: "s", Method: "m"})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 2*time.Second {
			t.Fatalf("expected virtual delay >= 2s, got %v", elapsed)
		}
	})
}
