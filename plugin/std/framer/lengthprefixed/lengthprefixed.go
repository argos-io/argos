// Package lengthprefixed implements a 4-byte big-endian length-prefixed transport.Framer.
package lengthprefixed

import (
	"encoding/binary"
	"io"
	"math"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Framer frames Packets with a 4-byte big-endian length header.
type Framer struct{}

func (Framer) Name() string { return "lengthprefixed" }

func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, errors.Wrap(errors.CodeDataLoss, "truncated length-prefixed header", err).
			WithDomain(errors.DomainProtocol)
	}
	length := binary.BigEndian.Uint32(hdr[:])
	if uint64(length) > uint64(math.MaxInt) || (maxBytes > 0 && int64(length) > int64(maxBytes)) {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"frame length %d exceeds max allowed %d", length, maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	payload := make([]byte, int(length))
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, errors.Wrap(errors.CodeDataLoss, "truncated length-prefixed payload", err).
				WithDomain(errors.DomainProtocol)
		}
	}
	return &transport.Packet{Payload: payload}, nil
}

func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "cannot write nil packet").WithDomain(errors.DomainProtocol)
	}
	n := len(pkt.Payload)
	if maxBytes > 0 && n > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"outgoing frame size %d exceeds max allowed %d", n, maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	if uint64(n) > math.MaxUint32 {
		return errors.Newf(errors.CodeResourceExhausted,
			"frame size %d exceeds uint32 limit", n).
			WithDomain(errors.DomainProtocol)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(n))
	if err := writeAll(w, hdr[:]); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed writing frame header", err).WithDomain(errors.DomainProtocol)
	}
	if n > 0 {
		if err := writeAll(w, pkt.Payload); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "failed writing frame payload", err).WithDomain(errors.DomainProtocol)
		}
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
