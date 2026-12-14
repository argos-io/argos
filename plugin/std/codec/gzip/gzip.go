// Package gzipcodec provides a stdlib compress/gzip Compressor enforcing
// decompression bomb size limits.
package gzipcodec

import (
	"bytes"
	"compress/gzip"
	"io"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Compressor implements codec.Compressor using standard gzip with bounded decompression.
type Compressor struct{}

func (Compressor) Name() string { return "gzip" }

func (Compressor) Compress(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if len(src) > 0 {
		if _, err := zw.Write(src); err != nil {
			return nil, errors.Wrap(errors.CodeInternal, "gzip compress write failed", err)
		}
	}
	if err := zw.Close(); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "gzip compress close failed", err)
	}
	return buf.Bytes(), nil
}

func (Compressor) Decompress(src []byte, maxDecompressedBytes int) ([]byte, error) {
	if len(src) == 0 {
		return nil, nil
	}
	if maxDecompressedBytes <= 0 {
		maxDecompressedBytes = transport.DefaultMaxDecompressedSize
	}
	zr, err := gzip.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid gzip payload", err).
			WithDomain(errors.DomainProtocol)
	}
	defer zr.Close()

	limited := io.LimitReader(zr, int64(maxDecompressedBytes)+1)
	out, err := io.ReadAll(limited)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "gzip decompress failed", err).
			WithDomain(errors.DomainProtocol)
	}
	if len(out) > maxDecompressedBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"decompressed gzip payload exceeds max size %d", maxDecompressedBytes).
			WithDomain(errors.DomainProtocol)
	}
	return out, nil
}
