// Package wholebody implements a bounded single-payload transport.Framer for HTTP
// Unary bodies (supporting empty 0-byte bodies such as HTTP GET without premature EOF).
package wholebody

import (
	"context"
	stderrors "errors"
	"io"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
)

// Framer reads an entire HTTP body as one Packet (returning io.EOF on subsequent reads)
// while strictly enforcing maxBytes bounds.
type Framer struct {
	consumed bool
}

// New returns a fresh per-stream wholebody Framer.
func New() *Framer {
	return &Framer{}
}

func (f *Framer) Name() string { return "wholebody" }

func (f *Framer) ReadPacket(r io.Reader, maxBytes int) (*transport.Packet, error) {
	if f.consumed {
		return nil, io.EOF
	}
	f.consumed = true

	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxRecvMsgSize
	}
	limited := io.LimitReader(r, int64(maxBytes)+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, wrapIOErr("failed reading HTTP body", err)
	}
	if len(data) > maxBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"HTTP body exceeds max allowed size %d", maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	return &transport.Packet{Payload: data}, nil
}

func (f *Framer) WritePacket(w io.Writer, pkt *transport.Packet, maxBytes int) error {
	if pkt == nil {
		return errors.New(errors.CodeInvalidArgument, "wholebody cannot write nil packet").
			WithDomain(errors.DomainProtocol)
	}
	if maxBytes <= 0 {
		maxBytes = transport.DefaultMaxSendMsgSize
	}
	if len(pkt.Payload) > maxBytes {
		return errors.Newf(errors.CodeResourceExhausted,
			"HTTP outgoing body size %d exceeds max allowed %d", len(pkt.Payload), maxBytes).
			WithDomain(errors.DomainProtocol)
	}
	b := pkt.Payload
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return wrapIOErr("failed writing HTTP body", err)
		}
		if n <= 0 {
			return wrapIOErr("failed writing HTTP body", io.ErrShortWrite)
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
