package ws_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/transport/ws"
	"github.com/coder/websocket"
)

func TestWSDescriptorAppliesConfig(t *testing.T) {
	t.Parallel()

	inst, err := ws.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{
		"listen":            "127.0.0.1:0",
		"max_recv_msg_size": 64,
		"allowed_origins":   []any{"https://good.example"},
		"subprotocols":      []any{"argos.test.v1"},
	}), nil)
	if err != nil {
		t.Fatalf("Descriptor.New: %v", err)
	}
	st, ok := inst.(*ws.ServerTransport)
	if !ok {
		t.Fatalf("instance type %T, want *ws.ServerTransport", inst)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := st.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				if _, err := ps.ReadPacket(sCtx); err != nil {
					return
				}
			}
		})
	}()
	defer func() {
		cancel()
		<-srvDone
	}()

	url := "ws://" + st.Addr() + "/x"
	// Foreign origin rejected by allowed_origins from config.
	_, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Origin": []string{"https://evil.example"}},
		Subprotocols: []string{"argos.test.v1"},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign Origin, got err=%v resp=%v", err, resp)
	}
	// Subprotocol restriction from config.
	_, resp, err = websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Origin": []string{"https://good.example"}},
		Subprotocols: []string{"other"},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported subprotocol, got err=%v resp=%v", err, resp)
	}
	// Allowed origin accepted; max_recv_msg_size from config enforced.
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Origin": []string{"https://good.example"}},
		Subprotocols: []string{"argos.test.v1"},
	})
	if err != nil {
		t.Fatalf("Dial with allowed origin: %v", err)
	}
	defer conn.CloseNow()
	if err := conn.Write(ctx, websocket.MessageBinary, []byte(strings.Repeat("y", 128))); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, _, readErr := conn.Read(ctx)
	if websocket.CloseStatus(readErr) != websocket.StatusMessageTooBig {
		t.Fatalf("expected 1009 from config max_recv_msg_size, got %v", readErr)
	}
}

func TestWSCloseTerminatesActiveConnections(t *testing.T) {
	t.Parallel()

	st, err := ws.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	accepted := make(chan struct{})
	srvDone := make(chan error, 1)
	go func() {
		// Serve ctx is never canceled: only Close may unblock the handler.
		srvDone <- st.ServePackets(context.Background(), func(_ context.Context, ps transport.PacketStream) {
			close(accepted)
			for {
				if _, err := ps.ReadPacket(context.Background()); err != nil {
					return
				}
			}
		})
	}()

	ct := ws.NewClientTransport()
	ps, err := ct.OpenPacketStream(t.Context(), transport.Target{Address: st.Addr()}, transport.StreamHead{Path: "/hold"})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer ps.Close()
	clientDone := make(chan error, 1)
	go func() {
		_, err := ps.ReadPacket(context.Background())
		clientDone <- err
	}()
	<-accepted

	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := st.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-srvDone:
	case <-time.After(10 * time.Second):
		t.Fatal("ServePackets did not return after Close; hijacked connection left open")
	}
	select {
	case err := <-clientDone:
		if err == nil {
			t.Fatal("expected client read to fail after server Close")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("client connection not closed by server Close")
	}
}

func TestWSHeaderFramingSendLimitAppliesToEncodedFrame(t *testing.T) {
	t.Parallel()

	st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolArgosPacket))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			<-sCtx.Done()
		})
	}()
	defer func() {
		cancel()
		<-srvDone
	}()

	ct := ws.NewClientTransport(ws.WithClientMaxSendMsgSize(100))
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{
		Path:  "/framed",
		Attrs: map[string]string{ws.AttrSubprotocol: ws.SubprotocolArgosPacket},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer ps.Close()
	// 90 raw bytes fit the limit, but base64 + JSON envelope does not.
	err = ps.WritePacket(ctx, &transport.Packet{Payload: []byte(strings.Repeat("a", 90))})
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted for oversized encoded frame, got %v", err)
	}
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: []byte("ok")}); err != nil {
		t.Fatalf("small framed write: %v", err)
	}
}

func TestWSDescriptorAppliesMaxSendMsgSize(t *testing.T) {
	t.Parallel()

	inst, err := ws.Descriptor().New(t.Context(), config.NewMapDecoder(map[string]any{
		"listen":            "127.0.0.1:0",
		"max_send_msg_size": 8,
	}), nil)
	if err != nil {
		t.Fatalf("Descriptor.New: %v", err)
	}
	st := inst.(*ws.ServerTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := st.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	writeErr := make(chan error, 1)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			if _, err := ps.ReadPacket(sCtx); err != nil {
				writeErr <- err
				return
			}
			writeErr <- ps.WritePacket(sCtx, &transport.Packet{Payload: []byte(strings.Repeat("z", 64))})
			<-sCtx.Done()
		})
	}()
	defer func() {
		cancel()
		<-srvDone
	}()

	ct := ws.NewClientTransport()
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{Path: "/send-limit"})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer ps.Close()
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: []byte("hi")}); err != nil {
		t.Fatalf("client WritePacket: %v", err)
	}
	select {
	case err := <-writeErr:
		if errors.CodeOf(err) != errors.CodeResourceExhausted {
			t.Fatalf("expected RESOURCE_EXHAUSTED from config max_send_msg_size, got %v", err)
		}
	case <-ctx.Done():
		t.Fatal("server handler never attempted the write")
	}
}
