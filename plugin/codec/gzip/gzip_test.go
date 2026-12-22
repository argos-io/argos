package gzipcodec_test

import (
	"bytes"
	"sync"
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

func TestGzipEmptyDecompressAndNewPooling(t *testing.T) {
	t.Parallel()
	pooled := gzipcodec.New()
	argostest.VerifyCompressor(t, pooled)

	for _, c := range []gzipcodec.Compressor{{}, *pooled} {
		for _, empty := range [][]byte{nil, {}} {
			if _, err := c.Decompress(empty, 1024); errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected CodeInvalidArgument for 0-byte payload (len=%d), got %v", len(empty), err)
			}
		}
	}

	// Exercise pool reuse concurrently under -race (including empty-payload error path).
	var wg sync.WaitGroup
	wg.Add(8)
	for range 8 {
		go func() {
			defer wg.Done()
			for range 16 {
				comp, err := pooled.Compress([]byte("pooled-gzip-payload"))
				if err != nil {
					t.Errorf("Compress: %v", err)
					return
				}
				got, err := pooled.Decompress(comp, 1024)
				if err != nil || string(got) != "pooled-gzip-payload" {
					t.Errorf("Decompress: got=%q err=%v", got, err)
					return
				}
				if _, err := pooled.Decompress(nil, 1024); errors.CodeOf(err) != errors.CodeInvalidArgument {
					t.Errorf("empty Decompress: got %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
