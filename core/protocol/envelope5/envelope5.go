// Package envelope5 implements the shared 5-byte [flags(1B)|length(4B BE)] Framer
// used identically by gRPC, gRPC-Web, and Connect Streaming.
package envelope5

import (
	"encoding/binary"
	"io"
	"math"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

const (
	// FlagCompressed indicates the frame payload is compressed (bit 0).
	FlagCompressed uint8 = 0x01
	// FlagEndStream marks a Connect EndStreamResponse frame (bit 1).
	FlagEndStream uint8 = 0x02
	// FlagGRPCWebTrailer marks an inline gRPC-Web trailers frame (bit 7).
	FlagGRPCWebTrailer uint8 = 0x80
)

// Framer implements transport.Framer for 5-byte prefixed message envelopes.
type Framer struct{}

func (Framer) Name() string { return "envelope5" }

func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, errors.Wrap(errors.CodeDataLoss, "truncated 5-byte envelope header", err).
			WithDomain(errors.DomainProtocol)
	}
	flags := hdr[0]
	length := binary.BigEndian.Uint32(hdr[1:5])

	if uint64(length) > uint64(math.MaxInt) || (maxBytes > 0 && int64(length) > int64(maxBytes)) {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"envelope5 frame size %d exceeds max allowed %d", length, maxBytes).
			WithDomain(errors.DomainProtocol)
	}

	payload := make([]byte, int(length))
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, errors.Wrap(errors.CodeDataLoss, "truncated envelope5 payload", err).
				WithDomain(errors.DomainProtocol)
		}
	}
	return &transport.Packet{
		Flags:   flags,
		Payload: payload,
	}, nil
}

func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "envelope5 cannot write nil packet").
			WithDomain(errors.DomainProtocol)
	}
	n := len(pkt.Payload)
	if maxBytes > 0 && n > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"envelope5 outgoing frame size %d exceeds max allowed %d", n, maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	if uint64(n) > math.MaxUint32 {
		return errors.Newf(errors.CodeResourceExhausted,
			"envelope5 frame size %d exceeds uint32 limit", n).
			WithDomain(errors.DomainProtocol)
	}
	var hdr [5]byte
	hdr[0] = pkt.Flags
	binary.BigEndian.PutUint32(hdr[1:5], uint32(n))
	if err := writeAll(w, hdr[:]); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed writing envelope5 header", err).
			WithDomain(errors.DomainProtocol)
	}
	if n > 0 {
		if err := writeAll(w, pkt.Payload); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "failed writing envelope5 payload", err).
				WithDomain(errors.DomainProtocol)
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
