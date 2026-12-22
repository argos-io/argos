// Package ndjson implements a bounded newline-delimited JSON/text transport.Framer
// suitable for Stdio/MCP and streaming line protocols.
package ndjson

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Framer reads and writes single-line '\n'-delimited frames without over-reading past delimiters.
type Framer struct{}

func (Framer) Name() string { return "ndjson" }

// ReadPacket reads one line. maxBytes <= 0 selects
// transport.DefaultMaxRecvMsgSize so a peer can never force an unbounded
// allocation.
func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	var (
		buf           []byte
		one           [1]byte
		br, hasByteRd = r.(io.ByteReader)
	)

	for {
		var (
			b    byte
			n    int
			err  error
		)
		if hasByteRd {
			b, err = br.ReadByte()
			if err == nil {
				n = 1
			}
		} else {
			n, err = r.Read(one[:])
			b = one[0]
		}
		if n > 0 {
			if b == '\n' {
				if len(buf) > 0 && buf[len(buf)-1] == '\r' {
					buf = buf[:len(buf)-1]
				}
				return &transport.Packet{Payload: buf}, nil
			}
			buf = append(buf, b)
			if len(buf) > maxBytes {
				return nil, errors.Newf(errors.CodeResourceExhausted,
					"ndjson line exceeded max size %d", maxBytes).
					WithDomain(errors.DomainProtocol)
			}
		}
		if err != nil {
			if err == io.EOF {
				if len(buf) == 0 {
					return nil, io.EOF
				}
				return nil, errors.New(errors.CodeDataLoss, "unterminated ndjson frame at EOF").
					WithDomain(errors.DomainProtocol)
			}
			return nil, wrapIOErr("ndjson read failed", err)
		}
	}
}

// ReadByteStreamPacket locks single-session ByteStreams across the entire line
// read when supported so concurrent streams cannot interleave bytes.
func (f Framer) ReadByteStreamPacket(bs transport.ByteStream, maxBytes int) (*transport.Packet, error) {
	if lr, ok := bs.(interface {
		WithLockedReader(func(io.Reader) (*transport.Packet, error)) (*transport.Packet, error)
	}); ok {
		return lr.WithLockedReader(func(r io.Reader) (*transport.Packet, error) {
			return f.ReadPacket(r, maxBytes)
		})
	}
	return f.ReadPacket(bs.Reader(), maxBytes)
}

// WritePacket writes one line. maxBytes <= 0 selects
// transport.DefaultMaxSendMsgSize.
func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "cannot write nil packet").WithDomain(errors.DomainProtocol)
	}
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxSendMsgSize
	}
	if len(pkt.Payload) > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"ndjson outgoing payload %d exceeds max size %d", len(pkt.Payload), maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	if bytes.IndexAny(pkt.Payload, "\r\n") >= 0 {
		return errors.New(errors.CodeInvalidArgument, "ndjson payload must not contain embedded CR or LF").
			WithDomain(errors.DomainProtocol)
	}
	frame := make([]byte, len(pkt.Payload)+1)
	copy(frame, pkt.Payload)
	frame[len(pkt.Payload)] = '\n'
	if err := writeAll(w, frame); err != nil {
		return wrapIOErr("ndjson payload write failed", err)
	}
	return nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func wrapIOErr(msg string, err error) error {
	var ae *errors.Error
	if stderrors.As(err, &ae) && ae != nil {
		return ae
	}
	switch {
	case stderrors.Is(err, context.Canceled):
		return errors.Wrap(errors.CodeCanceled, msg, err).WithDomain(errors.DomainProtocol)
	case stderrors.Is(err, context.DeadlineExceeded):
		return errors.Wrap(errors.CodeDeadlineExceeded, msg, err).WithDomain(errors.DomainProtocol)
	default:
		return errors.Wrap(errors.CodeUnavailable, msg, err).WithDomain(errors.DomainProtocol)
	}
}
