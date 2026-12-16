// Package ndjson implements a bounded newline-delimited JSON/text transport.Framer
// suitable for Stdio/MCP and streaming line protocols.
package ndjson

import (
	"bytes"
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
	var buf []byte
	var one [1]byte

	for {
		n, err := r.Read(one[:])
		if n > 0 {
			b := one[0]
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
			return nil, errors.Wrap(errors.CodeUnavailable, "ndjson read failed", err).
				WithDomain(errors.DomainProtocol)
		}
	}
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
	if bytes.IndexByte(pkt.Payload, '\n') >= 0 {
		return errors.New(errors.CodeInvalidArgument, "ndjson payload must not contain embedded newlines").
			WithDomain(errors.DomainProtocol)
	}
	if err := writeAll(w, pkt.Payload); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "ndjson payload write failed", err).WithDomain(errors.DomainProtocol)
	}
	if err := writeAll(w, []byte{'\n'}); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "ndjson delimiter write failed", err).WithDomain(errors.DomainProtocol)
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
