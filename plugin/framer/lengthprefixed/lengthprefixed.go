// Package lengthprefixed implements a 4-byte big-endian length-prefixed transport.Framer.
package lengthprefixed

import (
	"context"
	"encoding/binary"
	stderrors "errors"
	"io"
	"math"
	"slices"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Framer frames Packets with a 4-byte big-endian length header.
type Framer struct{}

func (Framer) Name() string { return "lengthprefixed" }

// ReadByteStreamPacket locks single-session ByteStreams across header+payload
// reads when supported so concurrent streams cannot interleave frames.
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

// initialPayloadChunk caps the initial up-front buffer allocation so a declared
// 4-byte length prefix cannot pin maxBytes of memory before payload bytes arrive.
const initialPayloadChunk = 64 << 10

// ReadPacket reads one frame. maxBytes <= 0 selects
// transport.DefaultMaxRecvMsgSize so a peer can never force an unbounded
// allocation.
func (Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	var hdr [4]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		if n == 0 && err == io.EOF {
			return nil, io.EOF
		}
		if n == 0 && !stderrors.Is(err, io.ErrUnexpectedEOF) {
			return nil, wrapIOErr("length-prefixed header read failed", err, true)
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
	payload, err := readPayload(r, int(length))
	if err != nil {
		if stderrors.Is(err, io.EOF) || stderrors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errors.Wrap(errors.CodeDataLoss, "truncated length-prefixed payload", err).
				WithDomain(errors.DomainProtocol)
		}
		return nil, wrapIOErr("length-prefixed payload read failed", err, true)
	}
	return &transport.Packet{Payload: payload}, nil
}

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
	payload := make([]byte, 0, min(length, initialPayloadChunk))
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
	if uint64(n) > math.MaxUint32 || n > math.MaxInt-4 {
		return errors.Newf(errors.CodeResourceExhausted,
			"frame size %d exceeds uint32 limit", n).
			WithDomain(errors.DomainProtocol)
	}
	frame := make([]byte, 4+n)
	binary.BigEndian.PutUint32(frame[:4], uint32(n))
	copy(frame[4:], pkt.Payload)
	if err := writeAll(w, frame); err != nil {
		return wrapIOErr("failed writing frame", err, false)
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

func wrapIOErr(msg string, err error, retryable bool) error {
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
		out := errors.Wrap(errors.CodeUnavailable, msg, err).WithDomain(errors.DomainProtocol)
		if retryable {
			out = out.WithRetryable(true)
		}
		return out
	}
}
