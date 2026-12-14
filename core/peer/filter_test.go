package peer_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/transport"
)

func TestPeerFiltersOneWayErrorPathsAndPacketFilter(t *testing.T) {
	t.Parallel()

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srvPS, cliPS := newPipePacketPair(runCtx)
	ctrl := &peerTestControl{}
	proto := &peerTestProto{ctrl: ctrl}

	var mu sync.Mutex
	var events []string
	record := func(s string) {
		mu.Lock()
		events = append(events, s)
		mu.Unlock()
	}

	inFilter := pipeline.FilterSpec{
		Name: "peer-in-audit",
		Interceptor: pipeline.HookFilter{
			Before: func(ctx context.Context, req *message.Envelope) (context.Context, error) {
				info, ok := pipeline.CallInfoFromContext(ctx)
				if !ok || info.Stage != pipeline.StagePeerInbound || info.Protocol != "test-peer" {
					t.Fatalf("expected PeerInbound CallInfo, got ok=%v info=%+v", ok, info)
				}
				record("in-before:" + info.FullMethod())
				return ctx, nil
			},
			After: func(_ context.Context, _ *message.Envelope, resp *message.Envelope, err error) (*message.Envelope, error) {
				record("in-after:" + errors.CodeOf(err).String())
				return resp, err
			},
		},
	}

	outFilter := pipeline.FilterSpec{
		Name: "peer-out-audit",
		Interceptor: pipeline.HookFilter{
			Before: func(ctx context.Context, req *message.Envelope) (context.Context, error) {
				info, ok := pipeline.CallInfoFromContext(ctx)
				if !ok || info.Stage != pipeline.StagePeerOutbound || info.Protocol != "test-peer" {
					t.Fatalf("expected PeerOutbound CallInfo, got ok=%v info=%+v", ok, info)
				}
				record("out-before:" + info.FullMethod() + ":" + info.Pattern.String())
				return ctx, nil
			},
		},
	}

	var pktSawControl atomic.Bool
	pktFilter := transport.PacketFilterSpec{
		Name: "peer-pkt",
		Filter: transport.FuncPacketFilter{
			Read: func(next transport.PacketHandler) transport.PacketHandler {
				return func(ctx context.Context, info transport.PacketInfo, pkt *transport.Packet) (*transport.Packet, error) {
					p, err := next(ctx, info, pkt)
					if err == nil && p != nil && p.Flags == 0x40 {
						pktSawControl.Store(true)
					}
					return p, err
				}
			},
		},
	}

	srvPeer := peer.New(srvPS, proto,
		peer.WithRole(peer.RoleServer),
		peer.WithInboundFilters(inFilter),
		peer.WithPacketFilters(pktFilter),
	)
	cliPeer := peer.New(cliPS, proto,
		peer.WithRole(peer.RoleClient),
		peer.WithOutboundFilters(outFilter),
	)

	oneWayDone := make(chan string, 1)
	_ = srvPeer.Handle(&contract.OperationSpec{
		Operation: &contract.Operation{Service: "mcp", Name: "Notify", Pattern: contract.PatternOneWay},
	}, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		m, _ := env.Body.(map[string]string)
		oneWayDone <- m["msg"]
		return nil, nil
	})

	srvDone := make(chan error, 1)
	cliDone := make(chan error, 1)
	go func() { srvDone <- srvPeer.Run(runCtx) }()
	go func() { cliDone <- cliPeer.Run(runCtx) }()

	// 1. Outbound OneWay notification returns nil immediately while hitting Outbound & Inbound filters
	_, err := cliPeer.Invoke(runCtx, &message.Envelope{
		Service: "mcp",
		Method:  "Notify",
		Pattern: message.PatternOneWay,
		Body:    map[string]string{"msg": "hello-notif"},
	}, nil)
	if err != nil {
		t.Fatalf("OneWay Peer.Invoke failed: %v", err)
	}
	if got := <-oneWayDone; got != "hello-notif" {
		t.Fatalf("expected hello-notif, got %q", got)
	}

	// 2. Unimplemented method still traverses PeerInbound FilterChain
	_, err = cliPeer.Invoke(runCtx, &message.Envelope{
		Service: "mcp",
		Method:  "Unknown",
		Pattern: message.PatternUnary,
		Body:    map[string]string{"x": "1"},
	}, nil)
	if err == nil {
		t.Fatalf("expected error on unknown peer method")
	}

	// Wait until Peer.Run finishes Handshake on srvPS before raw PacketStream writes.
	_ = srvPeer.Handle(&contract.OperationSpec{
		Operation: &contract.Operation{Service: "mcp", Name: "Echo", Pattern: contract.PatternUnary},
	}, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		return &message.Envelope{Service: "mcp", Method: "Echo", Body: map[string]string{"ok": "1"}}, nil
	})

	// Send control frame (Flags=0x40) and invalid packet directly via PacketStream to test control + decode error paths
	_ = cliPS.WritePacket(runCtx, &transport.Packet{Flags: 0x40, Payload: []byte("PING")})
	_ = cliPS.WritePacket(runCtx, &transport.Packet{
		Headers: message.Metadata{peer.HeaderCorrelationID: []string{"bad-1"}, peer.HeaderFrameKind: []string{peer.KindRequest}},
		Payload: []byte("not-json{"),
	})

	resp, err := cliPeer.Invoke(runCtx, &message.Envelope{Service: "mcp", Method: "Echo", Pattern: message.PatternUnary, Body: map[string]string{}}, nil)
	if err != nil || resp == nil {
		t.Fatalf("echo failed: %v", err)
	}

	cancel()
	_ = srvPS.Close()
	_ = cliPS.Close()
	<-srvDone
	<-cliDone

	mu.Lock()
	gotEvents := slices.Clone(events)
	mu.Unlock()

	if !pktSawControl.Load() {
		t.Fatalf("expected PacketFilter to observe control frame PING before ControlHandler")
	}
	for _, wantSub := range []string{
		"out-before:mcp/Notify:one_way",
		"in-before:mcp/Notify",
		"in-after:ok",
		"out-before:mcp/Unknown:unary",
		"in-before:mcp/Unknown",
		"in-after:unimplemented",
		"in-before:",
		"in-after:invalid_argument",
	} {
		if !slices.Contains(gotEvents, wantSub) {
			t.Fatalf("expected %q in peer events %v", wantSub, gotEvents)
		}
	}
}
