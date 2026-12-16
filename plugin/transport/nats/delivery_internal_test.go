package natstransport

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// fakeJSMsg implements the subset of jetstream.Msg used by jsDelivery.
type fakeJSMsg struct {
	jetstream.Msg
	termErr error
	acks    int
	terms   int
}

func (m *fakeJSMsg) Data() []byte                    { return []byte("payload") }
func (m *fakeJSMsg) Headers() nats.Header            { return nil }
func (m *fakeJSMsg) Subject() string                 { return "orders" }
func (m *fakeJSMsg) DoubleAck(context.Context) error { m.acks++; return nil }
func (m *fakeJSMsg) Term() error {
	m.terms++
	return m.termErr
}

func TestJSDeliveryDeadLetterFailureLeavesDeliveryUnsettled(t *testing.T) {
	t.Parallel()
	msg := &fakeJSMsg{}
	// A nil *nats.Conn makes the DLQ publish fail with ErrInvalidConnection.
	d := &jsDelivery{dlqSubject: "dlq.orders", msg: msg}
	err := d.DeadLetter(t.Context(), stderrors.New("boom"))
	if err == nil {
		t.Fatal("expected DeadLetter to fail when DLQ publish fails")
	}
	if _, ok := err.(*errors.Error); !ok {
		t.Fatalf("expected *errors.Error, got %T", err)
	}
	if msg.terms != 0 {
		t.Fatalf("message must not be terminated when the DLQ copy was not published")
	}
	// The delivery stays unsettled so the handler can still Ack/Nack it.
	if err := d.Ack(t.Context()); err != nil {
		t.Fatalf("Ack after failed DeadLetter: %v", err)
	}
	if msg.acks != 1 {
		t.Fatalf("expected Ack to reach the broker after failed DeadLetter, acks=%d", msg.acks)
	}
}

func TestJSDeliveryNackTermFailureIsRetryable(t *testing.T) {
	t.Parallel()
	msg := &fakeJSMsg{termErr: stderrors.New("term failed")}
	d := &jsDelivery{dlqSubject: "dlq.orders", msg: msg}
	if err := d.Nack(t.Context(), message.NackOptions{}); err == nil {
		t.Fatal("expected Nack(Term) failure")
	}
	msg.termErr = nil
	if err := d.Nack(t.Context(), message.NackOptions{}); err != nil {
		t.Fatalf("retry Nack: %v", err)
	}
	if msg.terms != 2 {
		t.Fatalf("expected retried Term, terms=%d", msg.terms)
	}
}

func TestCoreDeliveryDeadLetterWithoutDLQSubjectFails(t *testing.T) {
	t.Parallel()
	d := &coreDelivery{nc: &nats.Conn{}, msg: nats.NewMsg("orders")}
	if err := d.DeadLetter(context.Background(), nil); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("expected CodeFailedPrecondition, got %v", err)
	}
}

// limitJSMsg extends fakeJSMsg with metadata and Nak tracking.
type limitJSMsg struct {
	fakeJSMsg
	delivered uint64
	naks      int
}

func (m *limitJSMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.delivered}, nil
}
func (m *limitJSMsg) Nak() error { m.naks++; return nil }

func TestJSDeliveryNackRequeueWithinLimitNaks(t *testing.T) {
	t.Parallel()
	msg := &limitJSMsg{delivered: 3}
	d := &jsDelivery{dlqSubject: "dlq.orders", msg: msg, maxRedeliveries: 3}
	if err := d.Nack(t.Context(), message.NackOptions{Requeue: true}); err != nil {
		t.Fatal(err)
	}
	if msg.naks != 1 || msg.terms != 0 {
		t.Fatalf("naks=%d terms=%d, want 1/0", msg.naks, msg.terms)
	}
}

func TestJSDeliveryNackRequeuePastLimitDeadLetters(t *testing.T) {
	t.Parallel()
	msg := &limitJSMsg{delivered: 4}
	// nil *nats.Conn: the DLQ publish fails, so the message must stay unsettled.
	d := &jsDelivery{dlqSubject: "dlq.orders", msg: msg, maxRedeliveries: 3}
	if err := d.Nack(t.Context(), message.NackOptions{Requeue: true}); err == nil {
		t.Fatal("expected the past-limit Nack to attempt (and fail) the DLQ publish")
	}
	if msg.naks != 0 || msg.terms != 0 || d.done {
		t.Fatalf("past-limit message must be neither redelivered nor terminated without a DLQ copy: naks=%d terms=%d done=%v", msg.naks, msg.terms, d.done)
	}

	// Without a DLQ subject the message is terminated instead of redelivered forever.
	msg2 := &limitJSMsg{delivered: 4}
	d2 := &jsDelivery{msg: msg2, maxRedeliveries: 3}
	if err := d2.Nack(t.Context(), message.NackOptions{Requeue: true}); err != nil {
		t.Fatal(err)
	}
	if msg2.naks != 0 || msg2.terms != 1 || !d2.done {
		t.Fatalf("naks=%d terms=%d done=%v, want 0/1/true", msg2.naks, msg2.terms, d2.done)
	}
}

func TestSettleOversizedJSMsgSkipsDLQLoop(t *testing.T) {
	t.Parallel()
	msg := &fakeJSMsg{}
	// The message already lives on the DLQ subject: no republish (nil conn would fail), just Term.
	if err := settleOversizedJSMsg(msg, nil, Options{DLQSubject: "orders", MaxRecvMsgSize: 1}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.terms != 1 {
		t.Fatalf("terms=%d, want 1", msg.terms)
	}
	// A failed DLQ publish is reported but the poison message is still terminated.
	msg2 := &fakeJSMsg{}
	if err := settleOversizedJSMsg(msg2, nil, Options{DLQSubject: "dlq.orders", MaxRecvMsgSize: 1}); err == nil {
		t.Fatal("expected DLQ publish error to be reported")
	}
	if msg2.terms != 1 {
		t.Fatalf("terms=%d, want 1", msg2.terms)
	}
}

func TestCoreDeliverySettlesOnce(t *testing.T) {
	t.Parallel()
	// &nats.Conn{} is not connected: any publish fails.
	t.Run("ack_then_nack", func(t *testing.T) {
		t.Parallel()
		d := &coreDelivery{nc: &nats.Conn{}, dlqSubject: "dlq", msg: nats.NewMsg("orders")}
		if err := d.Ack(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := d.Nack(t.Context(), message.NackOptions{Requeue: true}); err != nil {
			t.Fatalf("Nack after Ack must be a no-op, got %v", err)
		}
		if err := d.DeadLetter(t.Context(), nil); err != nil {
			t.Fatalf("DeadLetter after Ack must be a no-op, got %v", err)
		}
	})
	t.Run("failed_dead_letter_stays_unsettled", func(t *testing.T) {
		t.Parallel()
		d := &coreDelivery{nc: &nats.Conn{}, dlqSubject: "dlq", msg: nats.NewMsg("orders")}
		if err := d.DeadLetter(t.Context(), stderrors.New("boom")); err == nil {
			t.Fatal("expected DLQ publish failure")
		}
		if d.done {
			t.Fatal("failed DeadLetter must not settle the delivery")
		}
		if err := d.Nack(t.Context(), message.NackOptions{}); err != nil {
			t.Fatal(err)
		}
		if !d.done {
			t.Fatal("Nack(drop) must settle the delivery")
		}
		if err := d.DeadLetter(t.Context(), nil); err != nil {
			t.Fatalf("DeadLetter after settlement must be a no-op, got %v", err)
		}
	})
}
