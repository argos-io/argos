package wholebody_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/std/framer/wholebody"
)

func TestWholeBodyFramer(t *testing.T) {
	t.Parallel()

	// Empty GET body returns one empty packet, then io.EOF.
	f := wholebody.New()
	pkt, err := f.ReadPacket(bytes.NewReader(nil), 1024)
	if err != nil || len(pkt.Payload) != 0 {
		t.Fatalf("expected empty first packet for GET body, got pkt=%+v err=%v", pkt, err)
	}
	if _, err := f.ReadPacket(bytes.NewReader(nil), 1024); err != io.EOF {
		t.Fatalf("expected io.EOF on second read, got %v", err)
	}

	// Oversized read rejected with CodeResourceExhausted.
	f2 := wholebody.New()
	if _, err := f2.ReadPacket(bytes.NewReader(bytes.Repeat([]byte("a"), 128)), 64); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized read, got %v", err)
	}

	// Oversized write rejected with CodeResourceExhausted.
	var sink bytes.Buffer
	if err := wholebody.New().WritePacket(&sink, &transport.Packet{Payload: bytes.Repeat([]byte("b"), 128)}, 64); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on oversized write, got %v", err)
	}
}
