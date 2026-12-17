package protocol_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/protocol"
	"github.com/argos-io/argos/core/protocol/envelope5"
	"github.com/argos-io/argos/core/transport"
)

func TestNegotiatorSkipsPeekForStdioAndSingleProtocolAndFIFOPendingAbort(t *testing.T) {
	t.Parallel()

	// A 3-byte frame ("{}\n") over single-protocol TCP or stdio must match without blocking on 8-byte peek.
	shortReader := bytes.NewReader([]byte("{}\n"))
	singleNeg := protocol.NewNegotiator(&stubProto{
		name:  "ndjson",
		match: func(transport.StreamHead) bool { return true },
	})
	p, outBS, err := singleNeg.MatchByteStream(&stubByteStream{
		head: transport.StreamHead{Scheme: "tcp"},
		r:    shortReader,
	}, 64)
	if err != nil || p.Name() != "ndjson" {
		t.Fatalf("single-protocol MatchByteStream failed: %v err=%v", p, err)
	}
	if len(outBS.Head().PeekedBytes) != 0 {
		t.Fatalf("expected zero peek on single catch-all protocol, got %q", outBS.Head().PeekedBytes)
	}

	// FIFOPending.Abort removes unsent slot so subsequent responses stay aligned.
	fifo := protocol.NewFIFOCorrelator()
	unsent, err := fifo.Enqueue()
	if err != nil {
		t.Fatal(err)
	}
	sent, err := fifo.Enqueue()
	if err != nil {
		t.Fatal(err)
	}
	unsent.Abort()
	if fifo.Len() != 1 {
		t.Fatalf("expected 1 queued waiter after Abort, got %d", fifo.Len())
	}
	if !fifo.ResolveNext(&transport.Packet{Payload: []byte("reply-for-sent")}) {
		t.Fatal("ResolveNext returned false")
	}
	pkt, err := sent.Wait(t.Context())
	if err != nil || string(pkt.Payload) != "reply-for-sent" {
		t.Fatalf("unexpected reply after pre-send Abort: %+v err=%v", pkt, err)
	}

	// envelope5.WritePacket with maxBytes <= 0 enforces DefaultMaxSendMsgSize.
	oversized := &transport.Packet{Payload: make([]byte, transport.DefaultMaxSendMsgSize+1)}
	if err := (envelope5.Framer{}).WritePacket(io.Discard, oversized, 0); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on default maxBytes<=0, got %v", err)
	}
}
