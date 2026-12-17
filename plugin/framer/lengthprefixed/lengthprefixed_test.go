package lengthprefixed_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/lengthprefixed"
	"github.com/argos-io/argos/testing/argostest"
)

func TestLengthPrefixedConformance(t *testing.T) {
	t.Parallel()

	f := lengthprefixed.Framer{}
	argostest.VerifyFramer(t, f, []byte{}, []byte("argos"), bytes.Repeat([]byte{0x42}, 8192))

	// Truncated header or huge header rejects safely before allocation.
	_, err := f.ReadPacket(bytes.NewReader([]byte{0x7F, 0xFF, 0xFF, 0xFF}), 1024)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted, got %v", err)
	}
}

// TestZeroMaxBytesDefaultsToBound verifies maxBytes <= 0 is not unbounded.
func TestZeroMaxBytesDefaultsToBound(t *testing.T) {
	t.Parallel()
	_, err := lengthprefixed.Framer{}.ReadPacket(bytes.NewReader([]byte{0x7F, 0xFF, 0xFF, 0xFF}), 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}

// TestZeroMaxBytesWriteDefaultsToBound verifies the write side also applies
// transport.DefaultMaxSendMsgSize when maxBytes <= 0.
func TestZeroMaxBytesWriteDefaultsToBound(t *testing.T) {
	t.Parallel()
	big := make([]byte, transport.DefaultMaxSendMsgSize+1)
	err := lengthprefixed.Framer{}.WritePacket(&bytes.Buffer{}, &transport.Packet{Payload: big}, 0)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted with maxBytes=0, got %v", err)
	}
}

func TestLargePayloadGeometricGrowthAndTruncatedHeaderBound(t *testing.T) {
	t.Parallel()

	f := lengthprefixed.Framer{}
	// Exercise geometric growth past the 64 KiB initial chunk.
	want := bytes.Repeat([]byte{0x5A, 0xA5, 0x3C}, 90<<10) // 270 KiB
	var wire bytes.Buffer
	if err := f.WritePacket(&wire, &transport.Packet{Payload: want}, 1<<20); err != nil {
		t.Fatalf("WritePacket large payload: %v", err)
	}
	got, err := f.ReadPacket(&wire, 1<<20)
	if err != nil {
		t.Fatalf("ReadPacket large payload: %v", err)
	}
	if !bytes.Equal(got.Payload, want) {
		t.Fatalf("large payload mismatch: got len=%d want len=%d", len(got.Payload), len(want))
	}

	// Declared 512 MiB frame (within 1 GiB maxBytes) with immediate EOF must fail
	// with CodeDataLoss after allocating only the initial 64 KiB chunk.
	hdrOnly := []byte{0x20, 0x00, 0x00, 0x00} // 512 MiB
	_, err = f.ReadPacket(bytes.NewReader(hdrOnly), 1<<30)
	if errors.CodeOf(err) != errors.CodeDataLoss {
		t.Fatalf("expected CodeDataLoss on truncated large frame, got %v", err)
	}
}
