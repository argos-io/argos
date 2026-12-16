package transport_test

import (
	"context"
	"testing"

	"github.com/argos-io/argos/core/transport"
)

func TestInboundPacketFilterNilResultDropsPacket(t *testing.T) {
	t.Parallel()
	raw := &stubPacketStream{reads: []*transport.Packet{
		{Payload: []byte("drop-me")},
		{Payload: []byte("keep")},
	}}
	dropper := transport.FuncPacketFilter{
		Read: func(next transport.PacketHandler) transport.PacketHandler {
			return func(ctx context.Context, info transport.PacketInfo, p *transport.Packet) (*transport.Packet, error) {
				pkt, err := next(ctx, info, p)
				if err == nil && pkt != nil && string(pkt.Payload) == "drop-me" {
					return nil, nil
				}
				return pkt, err
			}
		},
	}
	chain := transport.NewPacketFilterChain(transport.PacketFilterSpec{Name: "dropper", Filter: dropper})
	ps := chain.WrapPacketStream(raw, "binary", "", "")

	pkt, err := ps.ReadPacket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if pkt == nil || string(pkt.Payload) != "keep" {
		t.Fatalf("ReadPacket() = %v, want the packet after the dropped one", pkt)
	}
}
