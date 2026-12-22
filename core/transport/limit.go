package transport

import (
	"context"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

// LimitRecv enforces maxRecvBytes on the payload of every inbound packet read
// from ps, returning RESOURCE_EXHAUSTED when a packet exceeds it. It is the
// core-level guard for native PacketStreams (NATS/Kafka/WS/…) and for streams
// whose payload was transformed by PacketFilters after framing.
//
// Framed streams already bounded at or below maxRecvBytes (and not wrapped by
// PacketFilters) are returned unchanged, so the common path costs nothing.
// maxRecvBytes <= 0 selects DefaultMaxRecvMsgSize.
func LimitRecv(ps PacketStream, maxRecvBytes int) PacketStream {
	if ps == nil {
		return nil
	}
	if maxRecvBytes <= 0 {
		maxRecvBytes = DefaultMaxRecvMsgSize
	}
	switch s := ps.(type) {
	case *framedPacketStream:
		if s.maxRecvBytes <= maxRecvBytes {
			return ps
		}
	case *recvLimitedStream:
		if s.max <= maxRecvBytes {
			return ps
		}
	}
	return &recvLimitedStream{PacketStream: ps, max: maxRecvBytes}
}

type recvLimitedStream struct {
	PacketStream
	max int
}

func (l *recvLimitedStream) ResponseReady() bool {
	if ero, ok := l.PacketStream.(EarlyResponseObserver); ok {
		return ero.ResponseReady()
	}
	return false
}

func (l *recvLimitedStream) Unwrap() PacketStream { return l.PacketStream }

func (l *recvLimitedStream) ReadPacket(ctx context.Context) (*Packet, error) {
	for {
		pkt, err := l.PacketStream.ReadPacket(ctx)
		if err != nil || pkt == nil {
			return pkt, err
		}
		if len(pkt.Payload) > l.max {
			sizeErr := errors.Newf(errors.CodeResourceExhausted, "received message size %d exceeds limit %d", len(pkt.Payload), l.max).
				WithDomain(errors.DomainProtocol).
				WithRemediation("Reduce the message size or raise MaxRecvMsgSize on the receiving side.")
			if pkt.Delivery != nil {
				settleOversizedDelivery(ctx, pkt.Delivery, sizeErr)
				continue
			}
			return nil, sizeErr
		}
		return pkt, nil
	}
}

func settleOversizedDelivery(ctx context.Context, d message.Delivery, reason error) {
	base := ctx
	if base == nil {
		base = context.Background()
	}
	sCtx, cancel := context.WithTimeout(context.WithoutCancel(base), 5*time.Second)
	defer cancel()
	err := d.DeadLetter(sCtx, reason)
	if err != nil {
		code := errors.CodeOf(err)
		if code == errors.CodeUnimplemented || code == errors.CodeFailedPrecondition {
			_ = d.Nack(sCtx, message.NackOptions{Requeue: false, Reason: reason})
		}
	}
}

// LimitSend enforces maxSendBytes on the payload of every outbound packet written
// to ps, returning RESOURCE_EXHAUSTED when a packet exceeds it. It guards native
// PacketStreams (NATS/Kafka/WS/MemBus) and payloads enlarged by outbound PacketFilters.
// maxSendBytes <= 0 selects DefaultMaxSendMsgSize.
func LimitSend(ps PacketStream, maxSendBytes int) PacketStream {
	if ps == nil {
		return nil
	}
	if maxSendBytes <= 0 {
		maxSendBytes = DefaultMaxSendMsgSize
	}
	switch s := ps.(type) {
	case *framedPacketStream:
		if s.maxSendBytes <= maxSendBytes {
			return ps
		}
	case *sendLimitedStream:
		if s.max <= maxSendBytes {
			return ps
		}
	}
	return &sendLimitedStream{PacketStream: ps, max: maxSendBytes}
}

type sendLimitedStream struct {
	PacketStream
	max int
}

func (l *sendLimitedStream) ResponseReady() bool {
	if ero, ok := l.PacketStream.(EarlyResponseObserver); ok {
		return ero.ResponseReady()
	}
	return false
}

func (l *sendLimitedStream) Unwrap() PacketStream { return l.PacketStream }

func (l *sendLimitedStream) WritePacket(ctx context.Context, pkt *Packet) error {
	if pkt != nil && len(pkt.Payload) > l.max {
		return errors.Newf(errors.CodeResourceExhausted, "outgoing message size %d exceeds limit %d", len(pkt.Payload), l.max).
			WithDomain(errors.DomainProtocol).
			WithRemediation("Reduce the message size or raise MaxSendMsgSize on the sending side.")
	}
	return l.PacketStream.WritePacket(ctx, pkt)
}
