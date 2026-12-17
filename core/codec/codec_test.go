package codec_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

func TestIdentityCompressorEnforcesDefaultAndExplicitBounds(t *testing.T) {
	t.Parallel()

	c := codec.IdentityCompressor{}
	if c.Name() != "identity" {
		t.Fatalf("unexpected compressor name %q", c.Name())
	}
	src := []byte("argos-payload")
	comp, err := c.Compress(src)
	if err != nil || !bytes.Equal(comp, src) {
		t.Fatalf("Compress failed: got %q err=%v", comp, err)
	}
	out, err := c.Decompress(comp, 64)
	if err != nil || !bytes.Equal(out, src) {
		t.Fatalf("Decompress failed: got %q err=%v", out, err)
	}
	if _, err := c.Decompress(comp, 4); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on small max, got %v", err)
	}
	// maxDecompressedBytes <= 0 must enforce DefaultMaxDecompressedSize instead of unbounded pass-through.
	oversized := make([]byte, transport.DefaultMaxDecompressedSize+1)
	if _, err := c.Decompress(oversized, 0); errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted when maxDecompressedBytes <= 0, got %v", err)
	}
}

func TestRawSerializerAndRegistryLookup(t *testing.T) {
	t.Parallel()

	reg := codec.NewRegistry()
	ser, ok := reg.ResolveSerializer("application/octet-stream; charset=utf-8")
	if !ok || ser.Name() != "raw" {
		t.Fatalf("expected RawSerializer, got %v (%v)", ser, ok)
	}
	in := []byte("binary-frame")
	b, err := ser.Marshal(in)
	if err != nil || !bytes.Equal(b, in) {
		t.Fatalf("Marshal failed: %v", err)
	}
	var out []byte
	if err := ser.Unmarshal(b, &out); err != nil || !bytes.Equal(out, in) {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if _, err := ser.Marshal(123); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on non-byte input, got %v", err)
	}
	if err := ser.Unmarshal(b, (*[]byte)(nil)); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on nil *[]byte target, got %v", err)
	}
}
