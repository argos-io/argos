package kafkatransport

import (
	"bytes"
	"context"
	stderrors "errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/argos-io/argos/core/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestWatermarkTrackerOutOfOrderNackAndRetry(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var committed []int64
	var failNext bool
	tr := newWatermarkTracker(func(_ context.Context, rec *kgo.Record) error {
		mu.Lock()
		defer mu.Unlock()
		if failNext {
			failNext = false
			return stderrors.New("transient broker error")
		}
		committed = append(committed, rec.Offset)
		return nil
	})

	rec0 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 0}
	rec1 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}
	rec2 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 2}
	recP1 := &kgo.Record{Topic: "orders", Partition: 1, Offset: 10}

	tr.track(rec0)
	tr.track(rec1)
	tr.track(rec2)
	tr.track(recP1)

	// Partition 1 settles independently even while partition 0 offset 0 is unsettled.
	if err := tr.settle(t.Context(), recP1); err != nil {
		t.Fatalf("settle p1: %v", err)
	}
	if len(committed) != 1 || committed[0] != 10 {
		t.Fatalf("expected p1 commit 10, got %v", committed)
	}

	// Settle offsets 2 and 1 out-of-order: offset 0 is still pending, so NO commit may occur.
	if err := tr.settle(t.Context(), rec2); err != nil {
		t.Fatalf("settle 2: %v", err)
	}
	if err := tr.settle(t.Context(), rec1); err != nil {
		t.Fatalf("settle 1: %v", err)
	}
	if len(committed) != 1 {
		t.Fatalf("out-of-order settle must NOT advance commit past unsettled offset 0: got %v", committed)
	}

	// Simulate commit failure when offset 0 settles -> watermark must NOT advance yet.
	mu.Lock()
	failNext = true
	mu.Unlock()
	if err := tr.settle(t.Context(), rec0); err == nil {
		t.Fatal("expected commit error")
	}
	if len(committed) != 1 {
		t.Fatalf("failed commit should not record offset: %v", committed)
	}

	// Retry settling offset 0 -> commits contiguous watermark offset 2 once!
	if err := tr.settle(t.Context(), rec0); err != nil {
		t.Fatalf("retry settle 0: %v", err)
	}
	if len(committed) != 2 || committed[1] != 2 {
		t.Fatalf("expected single contiguous commit at offset 2, got %v", committed)
	}

	// Revoke discards tracked state cleanly.
	rec3 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 3}
	tr.track(rec3)
	tr.revoke(map[string][]int32{"orders": {0}})
	if err := tr.settle(t.Context(), rec3); err != nil {
		t.Fatalf("settle after revoke: %v", err)
	}
	if len(committed) != 2 {
		t.Fatalf("revoked partition must not commit, got %v", committed)
	}
}

func TestKafkaServerDropsDisallowedReplyTo(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	// cl is intentionally nil: a disallowed reply_to must be dropped BEFORE touching kgo.Client.
	ps := &kafkaPacketStream{
		ctx:                  t.Context(),
		topic:                "orders.cmd",
		isServer:             true,
		allowedReplyPrefixes: defaultOptions(WithTopic("orders.cmd")).effectiveReplyPrefixes(),
		logger:               logger,
	}

	err := ps.WritePacket(t.Context(), &transport.Packet{
		Attrs:   map[string]string{"mq.reply_to": "billing.charge"},
		Payload: []byte(`{"evil":true}`),
	})
	if err != nil {
		t.Fatalf("disallowed reply_to should be dropped cleanly, got err=%v", err)
	}
	if !strings.Contains(logBuf.String(), "disallowed reply_to") {
		t.Fatalf("expected warning log for disallowed reply_to, got %q", logBuf.String())
	}

	// Verify prefix boundary: "orders.cmd.replyevil" must NOT match "orders.cmd.reply".
	if isAllowedReplyTarget("orders.cmd.replyevil", ps.allowedReplyPrefixes) {
		t.Fatal("prefix boundary bypass: orders.cmd.replyevil should be disallowed")
	}
	if !isAllowedReplyTarget("orders.cmd.reply", ps.allowedReplyPrefixes) ||
		!isAllowedReplyTarget("orders.cmd.reply.client1", ps.allowedReplyPrefixes) {
		t.Fatal("default service reply prefix should be allowed")
	}
}
