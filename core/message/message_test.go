package message_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/argos-io/argos/core/message"
)

func TestMetadataAndEnvelopeCloneIsolation(t *testing.T) {
	t.Parallel()

	var nilEnv *message.Envelope
	if nilEnv.Clone() != nil || nilEnv.FullMethod() != "" {
		t.Fatalf("expected nil envelope helpers to return zero values")
	}

	m := message.EnsureMetadata(nil)
	m.Set("X-Trace-ID", "t1")
	m.Add("x-trace-id", "t2")
	if got := m.Get("X-TRACE-ID"); got != "t1" {
		t.Fatalf("Get = %q, want t1", got)
	}
	vals := m.Values("x-trace-id")
	if !slices.Equal(vals, []string{"t1", "t2"}) {
		t.Fatalf("Values = %v", vals)
	}
	vals[0] = "mutated"
	if m.Get("x-trace-id") != "t1" {
		t.Fatalf("Values slice mutation leaked into Metadata")
	}

	env := &message.Envelope{
		Service: "/order.v1.OrderService",
		Method:  "/GetOrder",
		Pattern: message.PatternUnary,
		Meta:    m,
		Raw:     []byte("raw-payload"),
	}
	if env.FullMethod() != "/order.v1.OrderService/GetOrder" {
		t.Fatalf("unexpected FullMethod %q", env.FullMethod())
	}
	env.Body = new(int)
	env.Session = &struct{ message.SessionView }{}
	env.Delivery = &struct{ message.Delivery }{}
	cp := env.Clone()
	if cp.Body != env.Body || cp.Session != env.Session || cp.Delivery != env.Delivery {
		t.Fatal("Clone must preserve shared references")
	}
	cp.Meta.Set("x-trace-id", "changed")
	cp.Raw[0] = 'X'
	if env.Meta.Get("x-trace-id") != "t1" || !bytes.Equal(env.Raw, []byte("raw-payload")) {
		t.Fatalf("Envelope.Clone shared mutable Meta or Raw")
	}
}
