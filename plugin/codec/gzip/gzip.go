// Package gzipcodec provides a stdlib compress/gzip Compressor enforcing
// decompression bomb size limits.
package gzipcodec

import (
	"bytes"
	"compress/gzip"
	"io"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

type compressorPools struct {
	writerPool sync.Pool
	readerPool sync.Pool
}

// Compressor implements codec.Compressor using standard gzip with bounded decompression.
// Call New() to enable instance-scoped writer/reader pooling; the zero value
// Compressor{} remains safe to copy and use without package-level mutable state.
type Compressor struct {
	pools *compressorPools
}

// New returns a Compressor with instance-scoped gzip writer and reader pools.
func New() *Compressor {
	return &Compressor{pools: &compressorPools{}}
}

func (Compressor) Name() string { return "gzip" }

func (c Compressor) Compress(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	var zw *gzip.Writer
	if c.pools != nil {
		if pooled, ok := c.pools.writerPool.Get().(*gzip.Writer); ok && pooled != nil {
			zw = pooled
			zw.Reset(&buf)
		}
	}
	if zw == nil {
		zw = gzip.NewWriter(&buf)
	}
	if len(src) > 0 {
		if _, err := zw.Write(src); err != nil {
			return nil, errors.Wrap(errors.CodeInternal, "gzip compress write failed", err)
		}
	}
	if err := zw.Close(); err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "gzip compress close failed", err)
	}
	if c.pools != nil {
		zw.Reset(io.Discard)
		c.pools.writerPool.Put(zw)
	}
	return buf.Bytes(), nil
}

func (c Compressor) Decompress(src []byte, maxDecompressedBytes int) ([]byte, error) {
	if maxDecompressedBytes <= 0 {
		maxDecompressedBytes = transport.DefaultMaxDecompressedSize
	}
	br := bytes.NewReader(src)
	var (
		zr  *gzip.Reader
		err error
	)
	if c.pools != nil {
		if pooled, ok := c.pools.readerPool.Get().(*gzip.Reader); ok && pooled != nil {
			if err = pooled.Reset(br); err != nil {
				return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid gzip payload", err).
					WithDomain(errors.DomainProtocol)
			}
			zr = pooled
		}
	}
	if zr == nil {
		zr, err = gzip.NewReader(br)
		if err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "invalid gzip payload", err).
				WithDomain(errors.DomainProtocol)
		}
	}
	defer func() {
		_ = zr.Close()
		if c.pools != nil {
			c.pools.readerPool.Put(zr)
		}
	}()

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
