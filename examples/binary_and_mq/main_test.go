package main

import (
	"testing"
)

func TestBinaryAndMQExample(t *testing.T) {
	t.Parallel()

	res, err := runDemo(t.Context())
	if err != nil {
		t.Fatalf("runDemo failed: %v", err)
	}
	if res.TCPMultiplexCalls != 8 {
		t.Fatalf("expected 8 multiplexed RPC calls, got %d", res.TCPMultiplexCalls)
	}
	if res.MQNackedCount != 1 || res.MQAckedCount != 1 {
		t.Fatalf("expected Nack=1 Ack=1, got Nack=%d Ack=%d", res.MQNackedCount, res.MQAckedCount)
	}
	if res.LastAckedEventID != "evt-100" {
		t.Fatalf("expected evt-100, got %q", res.LastAckedEventID)
	}
}
