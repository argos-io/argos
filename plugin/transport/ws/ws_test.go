package ws_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argos-io/argos/core/client"
	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/transport/ws"
	"github.com/argos-io/argos/testing/argostest"
	"github.com/coder/websocket"
)

func TestWSPacketTransportConformance(t *testing.T) {
	t.Parallel()

	argostest.VerifyPacketTransport(t, func(t *testing.T) (transport.PacketStream, transport.PacketStream, func()) {
		st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolArgosPacket))
		if err != nil {
			t.Fatalf("ws.Listen failed: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		accepted := make(chan transport.PacketStream, 1)
		go func() {
			_ = st.ServePackets(ctx, func(_ context.Context, ps transport.PacketStream) {
				accepted <- ps
				<-ctx.Done()
			})
		}()

		ct := ws.NewClientTransport()
		pub, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{
			Path:  "/conformance",
			Attrs: map[string]string{ws.AttrSubprotocol: ws.SubprotocolArgosPacket},
		})
		if err != nil {
			cancel()
			_ = st.Close(context.Background())
			t.Fatalf("OpenPacketStream failed: %v", err)
		}
		sub := <-accepted
		return sub, pub, func() {
			cancel()
			_ = pub.Close()
			_ = sub.Close()
			_ = ct.Close(context.Background())
			_ = st.Close(context.Background())
		}
	})
}

func TestWSOriginAndSubprotocolAndSizeLimit(t *testing.T) {
	t.Parallel()

	st, err := ws.Listen(
		"127.0.0.1:0",
		ws.WithSubprotocols(ws.SubprotocolJSON),
		ws.WithMaxRecvMsgSize(64),
	)
	if err != nil {
		t.Fatalf("ws.Listen failed: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srvReadErrCh := make(chan error, 4)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					srvReadErrCh <- err
					return
				}
				_ = ps.WritePacket(sCtx, pkt)
			}
		})
	}()
	defer func() {
		_ = st.Close(context.Background())
		<-srvDone
	}()

	// 1. Cross-origin rejection -> 403 Forbidden
	_, resp, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/echo", &websocket.DialOptions{
		HTTPHeader:   http.Header{"Origin": []string{"https://evil.example"}},
		Subprotocols: []string{ws.SubprotocolJSON},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden on evil Origin, got err=%v resp=%v", err, resp)
	}

	// 2. Missing / unsupported subprotocol -> 400 Bad Request
	_, resp2, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/echo", &websocket.DialOptions{
		Subprotocols: []string{"unsupported.proto"},
	})
	if err == nil || resp2 == nil || resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request on unsupported subprotocol, got err=%v resp=%v", err, resp2)
	}

	// 3. Client WritePacket limit exceeded -> CodeResourceExhausted
	ct := ws.NewClientTransport(ws.WithClientMaxRecvMsgSize(64), ws.WithClientMaxSendMsgSize(64))
	defer ct.Close(context.Background())
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{
		Path:  "/echo",
		Attrs: map[string]string{ws.AttrSubprotocol: ws.SubprotocolJSON},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	err = ps.WritePacket(ctx, &transport.Packet{
		Attrs:   map[string]string{ws.AttrMessageType: ws.MessageTypeText},
		Payload: []byte(strings.Repeat("x", 128)),
	})
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on >64 byte WritePacket, got %v", err)
	}
	_ = ps.Close()

	// 4. Raw oversized client frame -> server ReadPacket fails with CodeResourceExhausted & client sees StatusMessageTooBig (1009)
	rawOversized, _, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/echo", &websocket.DialOptions{
		Subprotocols: []string{ws.SubprotocolJSON},
	})
	if err != nil {
		t.Fatalf("Dial rawOversized failed: %v", err)
	}
	defer rawOversized.CloseNow()
	if err := rawOversized.Write(ctx, websocket.MessageText, []byte(strings.Repeat("y", 128))); err != nil {
		t.Fatalf("raw write failed: %v", err)
	}
	_, _, readErr := rawOversized.Read(ctx)
	if websocket.CloseStatus(readErr) != websocket.StatusMessageTooBig {
		t.Fatalf("expected WebSocket close status 1009 StatusMessageTooBig, got %v", readErr)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	var gotResExhausted bool
	for !gotResExhausted {
		select {
		case sErr := <-srvReadErrCh:
			if errors.CodeOf(sErr) == errors.CodeResourceExhausted {
				gotResExhausted = true
			}
		case <-waitCtx.Done():
			t.Fatal("expected server ReadPacket CodeResourceExhausted error")
		}
	}
}

func TestWSClientReadLimitResourceExhausted(t *testing.T) {
	t.Parallel()

	st, err := ws.Listen("127.0.0.1:0", ws.WithMaxRecvMsgSize(4096))
	if err != nil {
		t.Fatalf("ws.Listen failed: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			_ = ps.WritePacket(sCtx, &transport.Packet{
				Attrs:   map[string]string{ws.AttrMessageType: ws.MessageTypeBinary},
				Payload: []byte(strings.Repeat("z", 128)),
			})
		})
	}()
	defer st.Close(context.Background())

	ct := ws.NewClientTransport(ws.WithClientMaxRecvMsgSize(64))
	defer ct.Close(context.Background())
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{Path: "/big"})
	if err != nil {
		t.Fatalf("OpenPacketStream failed: %v", err)
	}
	defer ps.Close()
	_, err = ps.ReadPacket(ctx)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted on >64 byte WebSocket frame, got %v", err)
	}
}

func TestConnectWebSocketStreamingRFC008(t *testing.T) {
	t.Parallel()

	type echoMsg struct {
		Message string `json:"message"`
		Count   int32  `json:"count,omitempty"`
	}

	unaryOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "Echo",
			Pattern: contract.PatternUnary,
		},
		NewRequest:  func() any { return new(echoMsg) },
		NewResponse: func() any { return new(echoMsg) },
	}
	cliStreamOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "ClientStream",
			Pattern: contract.PatternClientStream,
		},
		NewRequest:  func() any { return new(echoMsg) },
		NewResponse: func() any { return new(echoMsg) },
	}
	bidiOp := &contract.OperationSpec{
		Operation: &contract.Operation{
			Service: "test.v1.EchoService",
			Name:    "BidiStream",
			Pattern: contract.PatternBidiStream,
		},
		NewRequest:  func() any { return new(echoMsg) },
		NewResponse: func() any { return new(echoMsg) },
	}

	st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolJSON, ws.SubprotocolProto))
	if err != nil {
		t.Fatalf("ws.Listen failed: %v", err)
	}

	var hits atomic.Int32
	srv := server.New(
		server.WithTransports(st),
		server.WithProtocols(ws.NewConnectProtocol(ws.WithHeaderAllowList("x-custom-meta"))),
	)
	_ = srv.RegisterUnary(unaryOp, func(_ context.Context, env *message.Envelope) (*message.Envelope, error) {
		hits.Add(1)
		return env, nil
	})
	_ = srv.RegisterStream(cliStreamOp, func(_ context.Context, s pipeline.Stream) error {
		if got := s.Meta().Get("x-custom-meta"); got != "ok" {
			return errors.Newf(errors.CodeFailedPrecondition, "stream.Meta missing x-custom-meta, got %q", got)
		}
		if got := s.Meta().Get("x-blocked-meta"); got != "" {
			return errors.Newf(errors.CodeFailedPrecondition, "stream.Meta leaked disallowed header %q", got)
		}
		var parts []string
		var sum int32
		for {
			env, err := s.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			if env.Meta.Get("x-custom-meta") != "ok" || env.Meta.Get("x-blocked-meta") != "" {
				return errors.Newf(errors.CodeFailedPrecondition, "Recv env.Meta mismatch: %+v", env.Meta)
			}
			m := env.Body.(*echoMsg)
			parts = append(parts, m.Message)
			sum += m.Count
		}
		return s.Send(&message.Envelope{Body: &echoMsg{Message: strings.Join(parts, "+"), Count: sum}})
	})
	_ = srv.RegisterStream(bidiOp, func(_ context.Context, s pipeline.Stream) error {
		for {
			env, err := s.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			m := env.Body.(*echoMsg)
			if m.Message == "abort" {
				return errors.New(errors.CodeAborted, "ws stream aborted").
					WithDetails(errors.Detail{Type: "google.rpc.ErrorInfo", Value: []byte("aborted")})
			}
			if err := s.Send(&message.Envelope{Body: &echoMsg{Message: "ws:" + m.Message, Count: m.Count * 2}}); err != nil {
				return err
			}
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	defer func() {
		cancel()
		_ = srv.Drain(context.Background())
		<-done
	}()

	ct := ws.NewClientTransport()
	defer ct.Close(context.Background())

	cli := client.New(
		client.WithTarget(st.Addr()),
		client.WithTransport(ct),
		client.WithProtocol(ws.NewConnectProtocol(ws.WithConnectCodecName("json"))),
		client.WithContracts(srv.Contracts()),
		client.WithSelector(&naming.Selector{}),
	)

	// 1. ClientStream (M -> B -> B -> C -> M -> B -> S{})
	cs, err := cli.OpenStream(ctx, "test.v1.EchoService", "ClientStream", message.Metadata{
		"x-custom-meta":  []string{"ok"},
		"x-blocked-meta": []string{"must-drop"},
	})
	if err != nil {
		t.Fatalf("OpenStream ClientStream failed: %v", err)
	}
	_ = cs.Send(&message.Envelope{Body: &echoMsg{Message: "a", Count: 10}})
	_ = cs.Send(&message.Envelope{Body: &echoMsg{Message: "b", Count: 20}})
	_ = cs.CloseSend()
	csResp, err := cs.Recv()
	if err != nil {
		t.Fatalf("ClientStream Recv failed: %v", err)
	}
	if csResp.Body.(*echoMsg).Message != "a+b" || csResp.Body.(*echoMsg).Count != 30 {
		t.Fatalf("ClientStream mismatch: %+v", csResp.Body)
	}
	if _, err := cs.Recv(); err != io.EOF {
		t.Fatalf("expected io.EOF after S{}, got %v", err)
	}

	// 2. BidiStream + midstream structured error
	bs, err := cli.OpenStream(ctx, "test.v1.EchoService", "BidiStream", nil)
	if err != nil {
		t.Fatalf("OpenStream BidiStream failed: %v", err)
	}
	_ = bs.Send(&message.Envelope{Body: &echoMsg{Message: "ping", Count: 7}})
	bResp, err := bs.Recv()
	if err != nil || bResp.Body.(*echoMsg).Message != "ws:ping" || bResp.Body.(*echoMsg).Count != 14 {
		t.Fatalf("BidiStream item mismatch: err=%v resp=%+v", err, bResp)
	}
	_ = bs.Send(&message.Envelope{Body: &echoMsg{Message: "abort"}})
	_, err = bs.Recv()
	ae := errors.From(err)
	if ae == nil || ae.Code != errors.CodeAborted || len(ae.Details) != 1 {
		t.Fatalf("expected CodeAborted with 1 Detail, got %+v", ae)
	}

	// 3. Raw RFC 008 Wire check: verify Unary rejection (unimplemented) & connect-timeout-ms=0 (deadline_exceeded)
	// send M[] then S{"error":...} in-band WITHOUT running handler.
	beforeHits := hits.Load()
	checkRawPreDispatchErr := func(path string, wantCode string) {
		rawConn, _, err := websocket.Dial(ctx, "ws://"+st.Addr()+path, &websocket.DialOptions{
			Subprotocols: []string{ws.SubprotocolJSON},
		})
		if err != nil {
			t.Fatalf("raw Dial(%s) failed: %v", path, err)
		}
		defer rawConn.CloseNow()
		typ1, frame1, err := rawConn.Read(ctx)
		if err != nil || typ1 != websocket.MessageText || string(frame1) != "M[]" {
			t.Fatalf("expected leading M[] text frame for %s, got typ=%v payload=%q err=%v", path, typ1, string(frame1), err)
		}
		typ2, frame2, err := rawConn.Read(ctx)
		if err != nil || typ2 != websocket.MessageText || len(frame2) < 2 || frame2[0] != 'S' {
			t.Fatalf("expected S{error} text frame for %s, got typ=%v payload=%q err=%v", path, typ2, string(frame2), err)
		}
		var endObj struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(frame2[1:], &endObj); err != nil || endObj.Error.Code != wantCode {
			t.Fatalf("expected code=%q on %s, got payload=%q err=%v", wantCode, path, string(frame2), err)
		}
	}

	checkRawPreDispatchErr("/test.v1.EchoService/Echo", "unimplemented")
	checkRawPreDispatchErr("/test.v1.EchoService/BidiStream?connect-timeout-ms=0", "deadline_exceeded")
	if hits.Load() != beforeHits {
		t.Fatalf("Unary handler executed over WebSocket despite RFC 008 rejection")
	}

	// 4. Raw RFC 008 wire handshake round-trip verifying M, B, C, S sequence
	rawBidi, _, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/test.v1.EchoService/BidiStream", &websocket.DialOptions{
		Subprotocols: []string{ws.SubprotocolJSON},
	})
	if err != nil {
		t.Fatalf("raw bidi Dial failed: %v", err)
	}
	defer rawBidi.CloseNow()
	if err := rawBidi.Write(ctx, websocket.MessageText, []byte(`M[["x-custom-meta","v1"]]`)); err != nil {
		t.Fatal(err)
	}
	if _, f, err := rawBidi.Read(ctx); err != nil || string(f) != "M[]" {
		t.Fatalf("expected M[], got %q err=%v", string(f), err)
	}
	if err := rawBidi.Write(ctx, websocket.MessageText, []byte(`B{"message":"raw","count":3}`)); err != nil {
		t.Fatal(err)
	}
	if typ, f, err := rawBidi.Read(ctx); err != nil || typ != websocket.MessageText || !strings.HasPrefix(string(f), `B{"message":"ws:raw"`) {
		t.Fatalf("expected B text echo frame, got typ=%v %q err=%v", typ, string(f), err)
	}
	if err := rawBidi.Write(ctx, websocket.MessageText, []byte("C")); err != nil {
		t.Fatal(err)
	}
	if typ, f, err := rawBidi.Read(ctx); err != nil || typ != websocket.MessageText || string(f) != "S{}" {
		t.Fatalf("expected S{} text end-stream frame, got typ=%v %q err=%v", typ, string(f), err)
	}
}

func TestWSPacketV1MalformedAndConnectWSHardening(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// 1. argos.packet.v1 malformed JSON and malformed base64 must return CodeDataLoss.
	stPkt, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolArgosPacket))
	if err != nil {
		t.Fatalf("ws.Listen: %v", err)
	}
	defer stPkt.Close(context.Background())

	readErrCh := make(chan error, 2)
	go func() {
		_ = stPkt.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			_, err := ps.ReadPacket(sCtx)
			readErrCh <- err
		})
	}()

	for _, badFrame := range []string{`{not-json`, `{"payload":"***not-base64***"}`} {
		rawConn, _, err := websocket.Dial(ctx, "ws://"+stPkt.Addr()+"/pkt", &websocket.DialOptions{
			Subprotocols: []string{ws.SubprotocolArgosPacket},
		})
		if err != nil {
			t.Fatalf("Dial badFrame: %v", err)
		}
		_ = rawConn.Write(ctx, websocket.MessageText, []byte(badFrame))
		if gotErr := <-readErrCh; errors.CodeOf(gotErr) != errors.CodeDataLoss {
			t.Fatalf("expected CodeDataLoss for %q, got %v", badFrame, gotErr)
		}
		_ = rawConn.CloseNow()
	}

	// 2. Duplicate / post-B server M[...] frames rejected with close code 3102 (CodeDataLoss),
	// and EndStreamResponse.Metadata wired <-> ps.Trailers().
	for _, mode := range []string{"duplicate_m", "post_b_m", "trailers_ok"} {
		stCustom, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolJSON))
		if err != nil {
			t.Fatalf("ws.Listen custom: %v", err)
		}
		go func(m string) {
			_ = stCustom.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
				// Read client leading M[...]
				_, _ = ps.ReadPacket(sCtx)
				switch m {
				case "duplicate_m":
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte("M[]")})
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte("M[]")})
					_, _ = ps.ReadPacket(sCtx)
				case "post_b_m":
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte("M[]")})
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`B{"ok":true}`)})
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte("M[]")})
					_, _ = ps.ReadPacket(sCtx)
				case "trailers_ok":
					srvProto := ws.NewConnectProtocol()
					_ = ps.WritePacket(sCtx, &transport.Packet{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte("M[]")})
					_ = ps.WriteHead(sCtx, transport.StreamHead{Attrs: map[string]string{"ws.connect.server_m_sent": "true"}})
					_ = ps.WriteTrailers(message.Metadata{"x-end-meta": []string{"done"}})
					sf := srvProto.Codec().(codec.StreamFinalizer)
					endPkt, _ := sf.EncodeStreamEnd(sCtx, ps, true, nil, nil, srvProto.CodecRegistry())
					_ = ps.WritePacket(sCtx, endPkt)
				}
			})
		}(mode)

		ct := ws.NewClientTransport()
		proto := ws.NewConnectProtocol(ws.WithConnectCodecName("json"))
		head := transport.StreamHead{
			Path:  "/svc/Bidi",
			Attrs: map[string]string{ws.AttrSubprotocol: ws.SubprotocolJSON},
		}
		ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: stCustom.Addr()}, head)
		if err != nil {
			t.Fatalf("OpenPacketStream(%s): %v", mode, err)
		}
		_, _ = proto.Handshaker().ClientHandshake(ctx, ps)

		switch mode {
		case "duplicate_m":
			first, err := ps.ReadPacket(ctx)
			if err != nil {
				t.Fatalf("ReadPacket duplicate_m: %v", err)
			}
			_, decErr := proto.Codec().DecodeResponse(ctx, ps, first, nil, proto.CodecRegistry())
			if errors.CodeOf(decErr) != errors.CodeDataLoss {
				t.Fatalf("expected CodeDataLoss on duplicate server M, got %v", decErr)
			}
			if ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
				t.Fatalf("expected close code 3102 on duplicate M, got %q", ps.Head().Attrs[ws.AttrCloseCode])
			}
		case "post_b_m":
			first, err := ps.ReadPacket(ctx)
			if err != nil {
				t.Fatalf("ReadPacket post_b_m 1: %v", err)
			}
			if _, decErr := proto.Codec().DecodeResponse(ctx, ps, first, nil, proto.CodecRegistry()); decErr != nil {
				t.Fatalf("expected first B to decode cleanly, got %v", decErr)
			}
			second, err := ps.ReadPacket(ctx)
			if err != nil {
				t.Fatalf("ReadPacket post_b_m 2: %v", err)
			}
			_, decErr := proto.Codec().DecodeResponse(ctx, ps, second, nil, proto.CodecRegistry())
			if errors.CodeOf(decErr) != errors.CodeDataLoss || ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
				t.Fatalf("expected CodeDataLoss + 3102 on post-B M, got err=%v code=%q", decErr, ps.Head().Attrs[ws.AttrCloseCode])
			}
		case "trailers_ok":
			first, err := ps.ReadPacket(ctx)
			if err != nil {
				t.Fatalf("ReadPacket trailers_ok: %v", err)
			}
			_, decErr := proto.Codec().DecodeResponse(ctx, ps, first, nil, proto.CodecRegistry())
			if decErr != io.EOF {
				t.Fatalf("expected io.EOF on S frame, got %v", decErr)
			}
			if got := ps.Trailers().Get("x-end-meta"); got != "done" {
				t.Fatalf("expected trailer x-end-meta=done, got %+v", ps.Trailers())
			}
		}

		_ = ps.Close()
		_ = ct.Close(context.Background())
		_ = stCustom.Close(context.Background())
	}

	// 3. Handshake HTTP error status mapping: 400 -> CodeInternal, 504 -> CodeUnavailable (retryable),
	// and message-only Connect JSON error body decoded.
	mux := http.NewServeMux()
	mux.HandleFunc("/400", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad handshake"))
	})
	mux.HandleFunc("/504-msg", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(`{"message":"upstream gateway timeout"}`))
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	tsHost := strings.TrimPrefix(ts.URL, "http://")

	ctCheck := ws.NewClientTransport()
	defer ctCheck.Close(context.Background())
	_, err400 := ctCheck.OpenPacketStream(ctx, transport.Target{Address: tsHost}, transport.StreamHead{Path: "/400"})
	if errors.CodeOf(err400) != errors.CodeInternal {
		t.Fatalf("expected HTTP 400 handshake rejection to map to CodeInternal, got %v", err400)
	}
	_, err504 := ctCheck.OpenPacketStream(ctx, transport.Target{Address: tsHost}, transport.StreamHead{Path: "/504-msg"})
	ae504 := errors.From(err504)
	if ae504 == nil || ae504.Code != errors.CodeUnavailable || !ae504.Retryable || !strings.Contains(ae504.Message, "upstream gateway timeout") {
		t.Fatalf("expected retryable CodeUnavailable with decoded message on HTTP 504, got %+v", ae504)
	}
}
