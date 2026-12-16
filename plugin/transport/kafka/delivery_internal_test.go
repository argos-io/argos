package kafkatransport

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaDeadLetterFailureLeavesDeliveryUnsettled(t *testing.T) {
	t.Parallel()
	// Nothing listens on this address: produce cannot succeed before ctx expires.
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	d := &kafkaDelivery{cl: cl, rec: &kgo.Record{Topic: "orders", Value: []byte("v")}, dlqTopic: "orders.dlq"}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	err = d.DeadLetter(ctx, stderrors.New("boom"))
	if err == nil {
		t.Fatal("expected DeadLetter to fail")
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error, got %T", err)
	}
	d.mu.Lock()
	done, produced := d.done, d.produced
	d.mu.Unlock()
	if done || produced {
		t.Fatalf("failed DeadLetter must leave delivery unsettled, done=%v produced=%v", done, produced)
	}
}

func TestKafkaDeadLetterWithoutDLQTopicFails(t *testing.T) {
	t.Parallel()
	d := &kafkaDelivery{rec: &kgo.Record{Topic: "orders"}}
	if err := d.DeadLetter(t.Context(), nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition, got %v", err)
	}
	if d.done {
		t.Fatal("delivery must not be marked settled after a failed DeadLetter")
	}
}

func TestKafkaClientCloseFlushBoundedByContext(t *testing.T) {
	t.Parallel()
	// Unreachable broker: buffered records can never be flushed.
	ct, err := NewClientTransport(WithBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	ct.mu.Lock()
	cl := ct.cl
	ct.mu.Unlock()
	cl.Produce(context.Background(), &kgo.Record{Topic: "orders", Value: []byte("buffered")}, nil)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	closed := make(chan struct{})
	go func() {
		_ = ct.Close(ctx)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("ClientTransport.Close blocked on Flush past its context deadline")
	}
}

func TestKafkaBoundedFlushHonorsCancellation(t *testing.T) {
	t.Parallel()
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	cl.Produce(context.Background(), &kgo.Record{Topic: "orders", Value: []byte("buffered")}, nil)
	// A cancelled parent without deadline must still return (via ctx) rather than block.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := boundedFlush(ctx, cl); err == nil {
		t.Fatal("expected flush of an unreachable broker to fail once the context is done")
	}
}
