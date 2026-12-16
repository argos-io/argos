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

// ReadPacket reads one frame. maxBytes <= 0 selects
// transport.DefaultMaxRecvMsgSize so a peer can never force an unbounded
// allocation.
func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, errors.Wrap(errors.CodeDataLoss, "truncated length-prefixed header", err).
			WithDomain(errors.DomainProtocol)
	}
	length := binary.BigEndian.Uint32(hdr[:])
	if uint64(length) > uint64(math.MaxInt) || int64(length) > int64(maxBytes) {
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

// WritePacket writes one frame. maxBytes <= 0 selects
// transport.DefaultMaxSendMsgSize.
func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "cannot write nil packet").WithDomain(errors.DomainProtocol)
	}
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxSendMsgSize
	}
	n := len(pkt.Payload)
	if n > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"outgoing frame size %d exceeds max allowed %d", n, maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	if uint64(n) > math.MaxUint32 {
		return errors.Newf(errors.CodeResourceExhausted,
			"frame size %d exceeds uint32 limit", n).
			WithDomain(errors.DomainProtocol)
	}
	frame := make([]byte, 4+n)
	binary.BigEndian.PutUint32(frame[:4], uint32(n))
	copy(frame[4:], pkt.Payload)
	if err := writeAll(w, frame); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed writing frame", err).WithDomain(errors.DomainProtocol)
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
