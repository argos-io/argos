package transport

import (
	"context"

	"github.com/argos-io/argos/core/errors"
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

func (l *recvLimitedStream) ReadPacket(ctx context.Context) (*Packet, error) {
	pkt, err := l.PacketStream.ReadPacket(ctx)
	if err != nil || pkt == nil {
		return pkt, err
	}
	if len(pkt.Payload) > l.max {
		return nil, errors.Newf(errors.CodeResourceExhausted, "received message size %d exceeds limit %d", len(pkt.Payload), l.max).
			WithDomain(errors.DomainProtocol).
			WithRemediation("Reduce the message size or raise MaxRecvMsgSize on the receiving side.")
	}
	return pkt, nil
}
