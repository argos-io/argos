package envelope5

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

func TestReadPacketRoundTripAcrossChunkBoundaries(t *testing.T) {
	t.Parallel()
	for _, size := range []int{0, 1, initialPayloadChunk, initialPayloadChunk + 1, 3*initialPayloadChunk + 17} {
		payload := bytes.Repeat([]byte{0xAB}, size)
		var buf bytes.Buffer
		if err := (Framer{}).WritePacket(&buf, &transport.Packet{Flags: FlagCompressed, Payload: payload}, 1<<22); err != nil {
			t.Fatalf("size %d: WritePacket: %v", size, err)
		}
		pkt, err := (Framer{}).ReadPacket(&buf, 1<<22)
		if err != nil {
			t.Fatalf("size %d: ReadPacket: %v", size, err)
		}
		if pkt.Flags != FlagCompressed || !bytes.Equal(pkt.Payload, payload) {
			t.Fatalf("size %d: payload mismatch (len %d)", size, len(pkt.Payload))
		}
	}
}

func TestReadPacketTruncatedLargeFrameDoesNotPreallocate(t *testing.T) {
	t.Parallel()
	var hdr [5]byte
	binary.BigEndian.PutUint32(hdr[1:], 4<<20)
	r := io.MultiReader(bytes.NewReader(hdr[:]), bytes.NewReader(make([]byte, 10)))
	_, err := (Framer{}).ReadPacket(r, 8<<20)
	if errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("ReadPacket() code = %v, want DataLoss", errors.CodeOf(err))
	}
}

func TestReadPacketDefaultsLimitWhenUnset(t *testing.T) {
	t.Parallel()
	var hdr [5]byte
	binary.BigEndian.PutUint32(hdr[1:], uint32(transport.DefaultMaxRecvMsgSize+1))
	_, err := (Framer{}).ReadPacket(bytes.NewReader(hdr[:]), 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("ReadPacket(maxBytes=0) code = %v, want ResourceExhausted", errors.CodeOf(err))
	}
}
