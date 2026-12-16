package protocol_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/transport"
)

func TestFIFOCorrelatorCancelledWaiterDoesNotShiftReplies(t *testing.T) {
	t.Parallel()
	f := protocol.NewFIFOCorrelator()
	first, err := f.Enqueue()
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.Enqueue()
	if err != nil {
		t.Fatal(err)
	}

	// Request #1 is abandoned by its caller before the in-order reply arrives.
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := first.Wait(cancelled); err == nil {
		t.Fatal("cancelled Wait() returned nil error")
	}

	f.ResolveNext(&transport.Packet{Payload: []byte("reply-1")})
	f.ResolveNext(&transport.Packet{Payload: []byte("reply-2")})

	pkt, err := second.Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if string(pkt.Payload) != "reply-2" {
		t.Fatalf("second waiter got %q, want reply-2 (reply misrouted after cancel)", pkt.Payload)
	}
}
