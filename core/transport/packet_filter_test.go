package transport_test

import (
	"context"
	"slices"
	"testing"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

type stubPacketStream struct {
	head    transport.StreamHead
	reads   []*transport.Packet
	written []*transport.Packet
}

func (s *stubPacketStream) Context() context.Context                              { return context.Background() }
func (s *stubPacketStream) Head() transport.StreamHead                            { return s.head }
func (s *stubPacketStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (s *stubPacketStream) Trailers() message.Metadata                            { return nil }
func (s *stubPacketStream) WriteTrailers(message.Metadata) error                  { return nil }
func (s *stubPacketStream) CloseWrite() error                                     { return nil }
func (s *stubPacketStream) Close() error                                          { return nil }

func (s *stubPacketStream) ReadPacket(context.Context) (*transport.Packet, error) {
	if len(s.reads) == 0 {
		return nil, errors.New(errors.CodeOutOfRange, "no packets")
	}
	pkt := s.reads[0]
	s.reads = s.reads[1:]
	return pkt, nil
}

func (s *stubPacketStream) WritePacket(_ context.Context, pkt *transport.Packet) error {
	s.written = append(s.written, pkt)
	return nil
}

func TestPacketFilterChainZeroOverheadOrderMatcherAndReload(t *testing.T) {
	t.Parallel()

	raw := &stubPacketStream{
		head: transport.StreamHead{Path: "/svc/Op", Attrs: map[string]string{"remote_addr": "10.0.0.5"}},
		reads: []*transport.Packet{
			{Payload: []byte("hello")},
			{Payload: []byte("bad")},
		},
	}

	// Empty chain returns exact underlying PacketStream with zero wrapper overhead.
	empty := transport.NewPacketFilterChain()
	if got := empty.WrapPacketStream(raw, "binary", "", ""); got != raw {
		t.Fatalf("expected empty PacketFilterChain to return raw PacketStream directly")
	}

	var trace []string
	outer := transport.FuncPacketFilter{
		Read: func(next transport.PacketHandler) transport.PacketHandler {
			return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
				trace = append(trace, "outer-read:"+info.Protocol+":"+string(info.Direction)+":"+info.PeerAddr)
				return next(ctx, info, pkt)
			}
		},
		Write: func(next transport.PacketHandler) transport.PacketHandler {
			return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
				trace = append(trace, "outer-write")
				return next(ctx, info, pkt)
			}
		},
	}
	hmacVerify := transport.FuncPacketFilter{
		Read: func(next transport.PacketHandler) transport.PacketHandler {
			return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
				trace = append(trace, "hmac-read")
				p, err := next(ctx, info, pkt)
				if err != nil {
					return nil, err
				}
				if string(p.Payload) == "bad" {
					return nil, errors.New(errors.CodeUnauthenticated, "invalid packet hmac")
				}
				return p, nil
			}
		},
	}

	specs := []transport.PacketFilterSpec{
		{
			Name:     "hmac",
			Priority: 200,
			Match:    transport.PacketMatcher{Protocols: []string{"binary"}, Directions: []transport.PacketDirection{transport.PacketDirectionInbound}},
			Filter:   hmacVerify,
		},
		{
			Name:     "outer",
			Priority: 100,
			Filter:   outer,
		},
	}
	transport.SortPacketFilterSpecs(specs)
	chain := transport.NewPacketFilterChain(specs...)

	wrapped := chain.WrapPacketStream(raw, "binary", "10.0.0.5", "127.0.0.1:9000")
	pkt1, err := wrapped.ReadPacket(t.Context())
	if err != nil || string(pkt1.Payload) != "hello" {
		t.Fatalf("first read failed: %v", err)
	}
	if err := wrapped.WritePacket(t.Context(), &transport.Packet{Payload: []byte("ok")}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_, err = wrapped.ReadPacket(t.Context())
	if errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated from hmac packet filter, got %v", err)
	}

	wantTrace := []string{
		"outer-read:binary:inbound:10.0.0.5",
		"hmac-read",
		"outer-write",
		"outer-read:binary:inbound:10.0.0.5",
		"hmac-read",
	}
	if !slices.Equal(trace, wantTrace) {
		t.Fatalf("unexpected trace:\n got: %v\nwant: %v", trace, wantTrace)
	}

	// Protocol mismatch ignores binary hmac filter cleanly.
	httpWrapped := chain.WrapPacketStream(&stubPacketStream{
		reads: []*transport.Packet{{Payload: []byte("bad")}},
	}, "httpjson", "", "")
	pktHTTP, err := httpWrapped.ReadPacket(t.Context())
	if err != nil || string(pktHTTP.Payload) != "bad" {
		t.Fatalf("expected httpjson read to bypass binary-only hmac filter, got %v", err)
	}

	// Atomic hot reload disables all filters on future reads.
	disabled := false
	chain.Replace(transport.PacketFilterSpec{Name: "off", Enabled: &disabled, Filter: outer})
	if chain.HasFilters() {
		t.Fatalf("expected no active filters after disabling")
	}
}
