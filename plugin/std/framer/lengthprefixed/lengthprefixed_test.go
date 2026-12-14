package lengthprefixed_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/plugin/std/framer/lengthprefixed"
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
