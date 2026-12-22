package kafkatransport

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/message"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestWatermarkTrackerRevokeFencesInFlightCommit(t *testing.T) {
	t.Parallel()

	inCommit := make(chan struct{})
	releaseCommit := make(chan struct{})
	var commits atomic.Int32
	tr := newWatermarkTracker(func(context.Context, *kgo.Record) error {
		close(inCommit)
		<-releaseCommit
		commits.Add(1)
		return nil
	})
	rec := &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}
	tr.track(rec)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = tr.settle(t.Context(), rec)
	}()
	<-inCommit

	revokeDone := make(chan struct{})
	go func() {
		tr.revoke(map[string][]int32{"orders": {0}})
		close(revokeDone)
	}()

	select {
	case <-revokeDone:
		t.Fatal("revoke returned before in-flight commitFn finished")
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseCommit)
	<-revokeDone
	wg.Wait()
	if commits.Load() != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", commits.Load())
	}
}

func TestKafkaReleaseOnDrainAndDescriptorConfigSchema(t *testing.T) {
	t.Parallel()

	var commits atomic.Int32
	tr := newWatermarkTracker(func(context.Context, *kgo.Record) error {
		commits.Add(1)
		return nil
	})
	rec0 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 0}
	rec1 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}
	tr.track(rec0)
	tr.track(rec1)

	d0 := &kafkaDelivery{tracker: tr, rec: rec0, hasGroup: true}
	if err := d0.ReleaseOnDrain(t.Context()); err != nil {
		t.Fatalf("ReleaseOnDrain: %v", err)
	}
	if err := d0.Ack(t.Context()); err != nil {
		t.Fatalf("Ack after ReleaseOnDrain must be no-op: %v", err)
	}
	if commits.Load() != 0 {
		t.Fatalf("ReleaseOnDrain must not commit, got %d", commits.Load())
	}

	desc := Descriptor()
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid ConfigSchema: %v", err)
	}
	props := schema["properties"].(map[string]any)
	if _, ok := props["allowed_reply_prefixes"]; !ok {
		t.Fatal("ConfigSchema missing allowed_reply_prefixes")
	}
	inst, err := desc.New(t.Context(), config.NewMapDecoder(map[string]any{
		"topic":                  "orders",
		"allowed_reply_prefixes": []any{"orders.reply", "audit.reply"},
	}), nil)
	if err != nil {
		t.Fatalf("Descriptor.New: %v", err)
	}
	st := inst.(*ServerTransport)
	if len(st.opts.AllowedReplyPrefixes) != 2 {
		t.Fatalf("unexpected AllowedReplyPrefixes: %v", st.opts.AllowedReplyPrefixes)
	}
	var _ message.DrainReleaser = (*kafkaDelivery)(nil)
}
