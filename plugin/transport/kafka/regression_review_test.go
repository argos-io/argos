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
	tr.revoke(map[string][]int32{"t": {0}})
	fresh := &kgo.Record{Topic: "t", Offset: 3}
	tr.track(fresh)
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
