package transport_test

import (
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

func TestLimitRecvEnforcesNativeAndFilteredPayloads(t *testing.T) {
	t.Parallel()

	raw := &stubPacketStream{reads: []*transport.Packet{
		{Payload: make([]byte, 8)},
		{Payload: make([]byte, 9)},
	}}
	limited := transport.LimitRecv(raw, 8)
	if pkt, err := limited.ReadPacket(t.Context()); err != nil || len(pkt.Payload) != 8 {
		t.Fatalf("payload at the limit must pass, got %v %v", pkt, err)
	}
	if _, err := limited.ReadPacket(t.Context()); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("oversized payload must be RESOURCE_EXHAUSTED, got %v", err)
	}
	if again := transport.LimitRecv(limited, 16); again != limited {
		t.Fatalf("an equally or more strictly limited stream must not be re-wrapped")
	}
}

func TestLimitRecvSkipsAlreadyBoundedFramedStreams(t *testing.T) {
	t.Parallel()

	framed := transport.Frame(nil, nil, 100, 100)
	if got := transport.LimitRecv(framed, 100); got != framed {
		t.Fatalf("framed stream bounded by the framer must be returned unchanged")
	}
	if got := transport.LimitRecv(framed, 50); got == framed {
		t.Fatalf("a stricter limit than the framer's must wrap the stream")
	}
}
