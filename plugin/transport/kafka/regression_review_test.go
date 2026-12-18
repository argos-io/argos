package kafkatransport

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestStaleAckAfterReassignment(t *testing.T) {
	t.Parallel()
	commits := 0
	tr := newWatermarkTracker(func(_ context.Context, r *kgo.Record) error { commits++; return nil })
	old := &kgo.Record{Topic: "t", Offset: 3}
	tr.track(old)
	d := &kafkaDelivery{tracker: tr, rec: old, hasGroup: true}
	revoked, ok := d.DeferredSettlement()
	if !ok || revoked == nil {
		t.Fatal("missing assignment lifetime")
	}
	tr.revoke(map[string][]int32{"t": {0}})
	fresh := &kgo.Record{Topic: "t", Offset: 3}
	tr.track(fresh)
	select {
	case <-revoked:
	default:
		t.Fatal("old delivery still active")
	}
	if _, ok := d.DeferredSettlement(); ok {
		t.Fatal("old delivery reserved again")
	}
	if _, ok := (&kafkaDelivery{tracker: tr, rec: fresh}).DeferredSettlement(); ok {
		t.Fatal("non-group handoff")
	}
	if _, ok := (&kafkaDelivery{tracker: tr, rec: fresh, hasGroup: true}).DeferredSettlement(); !ok {
		t.Fatal("new assignment cannot defer")
	}
	if err := tr.settle(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if commits != 0 {
		t.Fatal("stale record advanced current watermark")
	}
	if err := tr.settle(t.Context(), fresh); err != nil || commits != 1 {
		t.Fatalf("commits=%d err=%v", commits, err)
	}
}

func TestFailedDeferredAckBlocksLaterCommit(t *testing.T) {
	t.Parallel()
	var committed []int64
	attempts := 0
	tr := newWatermarkTracker(func(_ context.Context, r *kgo.Record) error {
		attempts++
		if attempts == 1 {
			return context.DeadlineExceeded
		}
		committed = append(committed, r.Offset)
		return nil
	})
	first := &kgo.Record{Topic: "t", Offset: 1}
	second := &kgo.Record{Topic: "t", Offset: 2}
	tr.track(first)
	tr.track(second)
	d := &kafkaDelivery{tracker: tr, rec: first, hasGroup: true}
	if _, ok := d.DeferredSettlement(); !ok {
		t.Fatal("handoff unavailable")
	}
	if err := d.Ack(t.Context()); err == nil {
		t.Fatal("expected commit timeout")
	}
	if err := tr.settle(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	if len(committed) > 0 {
		t.Fatalf("later ack advanced over a failed ack: %v", committed)
	}
	if err := d.Ack(t.Context()); err != nil || len(committed) != 1 || committed[0] != 2 {
		t.Fatalf("retry: %v %v", err, committed)
	}
}
