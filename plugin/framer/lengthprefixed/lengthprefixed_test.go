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
