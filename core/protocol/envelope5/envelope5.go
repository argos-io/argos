// Package envelope5 implements the shared 5-byte [flags(1B)|length(4B BE)] Framer
// used identically by gRPC, gRPC-Web, and Connect Streaming.
package envelope5

import (
	"encoding/binary"
	stderrors "errors"
	"io"
	"math"
	"slices"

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
	if n, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		if n == 0 && err != io.ErrUnexpectedEOF {
			var ae *errors.Error
			if stderrors.As(err, &ae) && ae != nil {
				return nil, ae
			}
			return nil, errors.Wrap(errors.CodeUnavailable, "failed reading envelope5 header", err).
				WithDomain(errors.DomainProtocol).WithRetryable(true)
		}
		return nil, errors.Wrap(errors.CodeDataLoss, "truncated 5-byte envelope header", err).
			WithDomain(errors.DomainProtocol)
	}
	flags := hdr[0]
	length := binary.BigEndian.Uint32(hdr[1:5])

	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	if uint64(length) > uint64(math.MaxInt) || int64(length) > int64(maxBytes) {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"envelope5 frame size %d exceeds max allowed %d", length, maxBytes).
			WithDomain(errors.DomainProtocol)
	}

	payload, err := readPayload(r, int(length))
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, errors.Wrap(errors.CodeDataLoss, "truncated envelope5 payload", err).
				WithDomain(errors.DomainProtocol)
		}
		var ae *errors.Error
		if stderrors.As(err, &ae) && ae != nil {
			return nil, ae
		}
		return nil, errors.Wrap(errors.CodeUnavailable, "failed reading envelope5 payload", err).
			WithDomain(errors.DomainProtocol).WithRetryable(true)
	}
	return &transport.Packet{
		Flags:   flags,
		Payload: payload,
	}, nil
}

// initialPayloadChunk bounds the up-front allocation for a frame; larger
// payloads grow geometrically (capped at the declared length) only as bytes
// actually arrive, so a header alone cannot pin a full-size buffer.
const initialPayloadChunk = 64 << 10

func readPayload(r io.Reader, length int) ([]byte, error) {
	if length <= initialPayloadChunk {
		payload := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(r, payload); err != nil {
				return nil, err
			}
		}
		return payload, nil
	}
	payload := make([]byte, 0, initialPayloadChunk)
	for len(payload) < length {
		if len(payload) == cap(payload) {
			payload = slices.Grow(payload, min(cap(payload), length-len(payload)))
		}
		end := min(cap(payload), length)
		n, err := io.ReadFull(r, payload[len(payload):end])
		payload = payload[:len(payload)+n]
		if err != nil {
			return nil, err
		}
	}
	return payload, nil
}

const largeFrameCopyThreshold = 32 << 10

func (Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "envelope5 cannot write nil packet").
			WithDomain(errors.DomainProtocol)
	}
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxSendMsgSize
	}
	n := len(pkt.Payload)
	if n > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"envelope5 outgoing frame size %d exceeds max allowed %d", n, maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	if uint64(n) > math.MaxUint32 || n > math.MaxInt-5 {
		return errors.Newf(errors.CodeResourceExhausted,
			"envelope5 frame size %d exceeds uint32 limit", n).
			WithDomain(errors.DomainProtocol)
	}
	if n > largeFrameCopyThreshold {
		var hdr [5]byte
		hdr[0] = pkt.Flags
		binary.BigEndian.PutUint32(hdr[1:5], uint32(n))
		if err := writeAll(w, hdr[:]); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "failed writing envelope5 header", err).
				WithDomain(errors.DomainProtocol)
		}
		if err := writeAll(w, pkt.Payload); err != nil {
			return errors.Wrap(errors.CodeUnavailable, "failed writing envelope5 payload", err).
				WithDomain(errors.DomainProtocol)
		}
		return nil
	}
	frame := make([]byte, 5+n)
	frame[0] = pkt.Flags
	binary.BigEndian.PutUint32(frame[1:5], uint32(n))
	copy(frame[5:], pkt.Payload)
	if err := writeAll(w, frame); err != nil {
		return errors.Wrap(errors.CodeUnavailable, "failed writing envelope5 frame", err).
			WithDomain(errors.DomainProtocol)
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
