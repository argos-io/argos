package gzipcodec_test

import (
	"bytes"
	"testing"

	"github.com/argos-io/argos/core/errors"
	gzipcodec "github.com/argos-io/argos/plugin/codec/gzip"
	"github.com/argos-io/argos/testing/argostest"
)

func TestGzipCompressorConformance(t *testing.T) {
	t.Parallel()
	argostest.VerifyCompressor(t, gzipcodec.Compressor{})
}

func TestGzipRoundTripAndDecompressionBomb(t *testing.T) {
	t.Parallel()

	c := gzipcodec.Compressor{}
	plain := bytes.Repeat([]byte("argos-compressible-block-"), 200) // ~5KB
	compressed, err := c.Compress(plain)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}
	if len(compressed) >= len(plain) {
		t.Fatalf("expected compressed output smaller than plain (%d vs %d)", len(compressed), len(plain))
	}

	got, err := c.Decompress(compressed, 16*1024)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("Decompress roundtrip failed: err=%v len=%d", err, len(got))
	}

	// Decompression bomb check: tiny compressed input expanding beyond maxDecompressedBytes (256 bytes).
	_, err = c.Decompress(compressed, 256)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on decompression bomb, got %v", err)
	}
}
