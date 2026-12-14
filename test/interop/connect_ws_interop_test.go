package interop_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/argos-io/argos/core/client"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/naming"
	"github.com/argos-io/argos/core/server"
	protocodec "github.com/argos-io/argos/plugin/codec/proto"
	"github.com/argos-io/argos/plugin/transport/ws"
	echov1 "github.com/argos-io/argos/test/interop/gen/echov1"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestInteropConnectWebSocketRFC008(t *testing.T) {
	t.Parallel()

	t.Run("ArgosConnectWSClient_To_ArgosConnectWSServer_ProtoAndJSON", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolProto, ws.SubprotocolJSON))
		if err != nil {
			t.Fatalf("ws.Listen failed: %v", err)
		}
		srv := server.New(
			server.WithTransports(st),
			server.WithProtocols(ws.NewConnectProtocol(ws.WithConnectRegistry(protocodec.NewRegistry()))),
		)
		if err := echov1.RegisterEchoServiceServer(srv, &argosEchoImpl{}); err != nil {
			t.Fatalf("RegisterEchoServiceServer failed: %v", err)
		}

		sCtx, sCancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- srv.Serve(sCtx) }()
		defer func() {
			sCancel()
			_ = srv.Drain(context.Background())
			<-done
		}()

		ct := ws.NewClientTransport()
		defer ct.Close(context.Background())

		for _, codecName := range []string{"proto", "json"} {
			cli := client.New(
				client.WithTarget(st.Addr()),
				client.WithTransport(ct),
				client.WithProtocol(ws.NewConnectProtocol(
					ws.WithConnectRegistry(protocodec.NewRegistry()),
					ws.WithConnectCodecName(codecName),
				)),
				client.WithContracts(contractsFromDoc()),
				client.WithSelector(&naming.Selector{}),
			)
			ec := echov1.NewEchoServiceClient(cli)

			// 1. ClientStream with > 2^53 int64 fidelity
			cs, err := ec.ClientStream(ctx)
			if err != nil {
				t.Fatalf("[%s] OpenStream ClientStream failed: %v", codecName, err)
			}
			_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "w1", Count: largeSafeInt64}})
			_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "w2", Count: 1}})
			_ = cs.CloseSend()
			res, err := cs.Recv()
			if err != nil {
				t.Fatalf("[%s] ClientStream Recv failed: %v", codecName, err)
			}
			gotResp := res.Body.(*echov1.EchoResponse)
			if gotResp.Message != "w1,w2" || gotResp.Count != largeSafeInt64+1 {
				t.Fatalf("[%s] ClientStream int64 fidelity mismatch: %+v", codecName, gotResp)
			}
			if _, err := cs.Recv(); err != io.EOF {
				t.Fatalf("[%s] expected io.EOF after ClientStream S{}, got %v", codecName, err)
			}

			// 2. BidiStream + midstream error detail roundtrip via ServerStream? Use Bidi or check ServerStream abort on Connect WS.
			bs, err := ec.BidiStream(ctx)
			if err != nil {
				t.Fatalf("[%s] OpenStream BidiStream failed: %v", codecName, err)
			}
			_ = bs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "m1", Count: largeSafeInt64}})
			item, err := bs.Recv()
			if err != nil {
				t.Fatalf("[%s] BidiStream Recv failed: %v", codecName, err)
			}
			if item.Body.(*echov1.EchoResponse).Count != largeSafeInt64*2 || item.Body.(*echov1.EchoResponse).Message != "bidi:m1" {
				t.Fatalf("[%s] BidiStream item mismatch: %+v", codecName, item.Body)
			}
			_ = bs.CloseSend()
			if _, err := bs.Recv(); err != io.EOF {
				t.Fatalf("[%s] expected io.EOF after BidiStream C->S{}, got %v", codecName, err)
			}
		}

		// 3. Raw RFC 008 Protobuf wire check: binary B frames decode directly with google.golang.org/protobuf/proto.
		rawConn, _, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/echo.v1.EchoService/BidiStream", &websocket.DialOptions{
			Subprotocols: []string{ws.SubprotocolProto},
		})
		if err != nil {
			t.Fatalf("raw Proto Dial failed: %v", err)
		}
		defer rawConn.CloseNow()

		if err := rawConn.Write(ctx, websocket.MessageText, []byte("M[]")); err != nil {
			t.Fatal(err)
		}
		if typ, f, err := rawConn.Read(ctx); err != nil || typ != websocket.MessageText || string(f) != "M[]" {
			t.Fatalf("expected M[] text frame, got typ=%v payload=%q err=%v", typ, string(f), err)
		}
		pbReqBytes, _ := proto.Marshal(&echov1.EchoRequest{Message: "wire", Count: largeSafeInt64})
		if err := rawConn.Write(ctx, websocket.MessageBinary, append([]byte{'B'}, pbReqBytes...)); err != nil {
			t.Fatal(err)
		}
		typ, respFrame, err := rawConn.Read(ctx)
		if err != nil || typ != websocket.MessageBinary || len(respFrame) < 2 || respFrame[0] != 'B' {
			t.Fatalf("expected binary B frame from Connect WS Proto server, got typ=%v len=%d err=%v", typ, len(respFrame), err)
		}
		var rawPBResp echov1.EchoResponse
		if err := proto.Unmarshal(respFrame[1:], &rawPBResp); err != nil {
			t.Fatalf("proto.Unmarshal(B frame) failed: %v", err)
		}
		if rawPBResp.Message != "bidi:wire" || rawPBResp.Count != largeSafeInt64*2 {
			t.Fatalf("raw PB response mismatch: %+v", &rawPBResp)
		}
		if err := rawConn.Write(ctx, websocket.MessageText, []byte("C")); err != nil {
			t.Fatal(err)
		}
		if typ, f, err := rawConn.Read(ctx); err != nil || typ != websocket.MessageText || string(f) != "S{}" {
			t.Fatalf("expected S{}, got typ=%v %q err=%v", typ, string(f), err)
		}
		_ = rawConn.Close(websocket.StatusNormalClosure, "")
	})

	t.Run("ArgosConnectWSClient_To_OfficialConnectGoServer_ViaRFC008Bridge", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		// Official connect-go HTTP/2 (h2c) handlers for ClientStream & BidiStream
		mux := http.NewServeMux()
		mux.Handle("/echo.v1.EchoService/ClientStream", connect.NewClientStreamHandler(
			"/echo.v1.EchoService/ClientStream",
			func(_ context.Context, cs *connect.ClientStream[echov1.EchoRequest]) (*connect.Response[echov1.EchoResponse], error) {
				var msgs []string
				var total int64
				for cs.Receive() {
					msgs = append(msgs, cs.Msg().Message)
					total += cs.Msg().Count
				}
				if cs.Err() != nil {
					return nil, cs.Err()
				}
				return connect.NewResponse(&echov1.EchoResponse{
					Message: "cgo-ws:" + strings.Join(msgs, "+"),
					Count:   total,
				}), nil
			},
		))
		mux.Handle("/echo.v1.EchoService/BidiStream", connect.NewBidiStreamHandler(
			"/echo.v1.EchoService/BidiStream",
			func(_ context.Context, bs *connect.BidiStream[echov1.EchoRequest, echov1.EchoResponse]) error {
				for {
					req, err := bs.Receive()
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return err
					}
					if req.Message == "abort_with_detail" {
						ce := connect.NewError(connect.CodeAborted, errors.New("cgo ws aborted"))
						if det, err := connect.NewErrorDetail(wrapperspb.String("cgo-ws-detail")); err == nil {
							ce.AddDetail(det)
						}
						return ce
					}
					if err := bs.Send(&echov1.EchoResponse{
						Message: "cgo-ws-bidi:" + req.Message,
						Count:   req.Count * 3,
					}); err != nil {
						return err
					}
				}
			},
		))

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen failed: %v", err)
		}
		defer ln.Close()
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetHTTP2(true)
		p.SetUnencryptedHTTP2(true)
		httpSrv := &http.Server{Handler: mux, Protocols: &p}
		go func() { _ = httpSrv.Serve(ln) }()
		defer httpSrv.Close()

		h2cCli := newHTTPClientH2C()
		cgoBase := "http://" + ln.Addr().String()

		// Thin RFC 008 WebSocket-to-Connect-H2C adapter in test
		bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
				Subprotocols:       []string{ws.SubprotocolProto, ws.SubprotocolJSON},
				InsecureSkipVerify: true,
			})
			if err != nil {
				return
			}
			defer conn.Close(websocket.StatusNormalClosure, "")

			subproto := conn.Subprotocol()
			codecSub := strings.TrimPrefix(subproto, ws.SubprotocolPrefix)
			bodyMsgType := websocket.MessageBinary
			if codecSub == "json" {
				bodyMsgType = websocket.MessageText
			}

			// 1. Read client M[...] then emit server M[]
			mTyp, mPayload, err := conn.Read(r.Context())
			if err != nil || mTyp != websocket.MessageText || len(mPayload) < 2 || mPayload[0] != 'M' {
				return
			}
			var clientMeta [][]string
			_ = json.Unmarshal(mPayload[1:], &clientMeta)
			if err := conn.Write(r.Context(), websocket.MessageText, []byte("M[]")); err != nil {
				return
			}

			// 2. Open upstream Connect h2c Streaming request piped to connect-go server
			pr, pw := io.Pipe()
			upReq, _ := http.NewRequestWithContext(r.Context(), "POST", cgoBase+r.URL.Path, pr)
			upReq.Header.Set("Content-Type", "application/connect+"+codecSub)
			upReq.Header.Set("Connect-Protocol-Version", "1")
			for _, row := range clientMeta {
				if len(row) >= 2 {
					for _, v := range row[1:] {
						upReq.Header.Add(row[0], v)
					}
				}
			}

			// Forward client B / C frames -> 5-byte envelope5 on pw
			go func() {
				defer pw.Close()
				for {
					_, msg, err := conn.Read(r.Context())
					if err != nil || len(msg) == 0 {
						return
					}
					switch msg[0] {
					case 'C':
						return
					case 'B':
						var hdr [5]byte
						binary.BigEndian.PutUint32(hdr[1:5], uint32(len(msg)-1))
						if _, wErr := pw.Write(hdr[:]); wErr != nil {
							return
						}
						if _, wErr := pw.Write(msg[1:]); wErr != nil {
							return
						}
					}
				}
			}()

			upResp, err := h2cCli.Do(upReq)
			if err != nil {
				return
			}
			defer upResp.Body.Close()

			// Forward 5-byte envelope5 response frames -> WS B or S
			for {
				var hdr [5]byte
				if _, err := io.ReadFull(upResp.Body, hdr[:]); err != nil {
					return
				}
				n := binary.BigEndian.Uint32(hdr[1:5])
				payload := make([]byte, n)
				if _, err := io.ReadFull(upResp.Body, payload); err != nil {
					return
				}
				if hdr[0]&0x02 != 0 {
					_ = conn.Write(r.Context(), websocket.MessageText, append([]byte{'S'}, payload...))
					return
				}
				if err := conn.Write(r.Context(), bodyMsgType, append([]byte{'B'}, payload...)); err != nil {
					return
				}
			}
		}))
		defer bridgeSrv.Close()

		bridgeAddr := strings.TrimPrefix(bridgeSrv.URL, "http://")
		ct := ws.NewClientTransport()
		defer ct.Close(context.Background())

		for _, codecName := range []string{"proto", "json"} {
			cli := client.New(
				client.WithTarget(bridgeAddr),
				client.WithTransport(ct),
				client.WithProtocol(ws.NewConnectProtocol(
					ws.WithConnectRegistry(protocodec.NewRegistry()),
					ws.WithConnectCodecName(codecName),
				)),
				client.WithContracts(contractsFromDoc()),
				client.WithSelector(&naming.Selector{}),
			)
			ec := echov1.NewEchoServiceClient(cli)

			cs, err := ec.ClientStream(ctx)
			if err != nil {
				t.Fatalf("[%s] official bridge ClientStream failed: %v", codecName, err)
			}
			_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "p", Count: 5}})
			_ = cs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "q", Count: largeSafeInt64}})
			_ = cs.CloseSend()
			res, err := cs.Recv()
			if err != nil {
				t.Fatalf("[%s] official bridge ClientStream Recv failed: %v", codecName, err)
			}
			got := res.Body.(*echov1.EchoResponse)
			if got.Message != "cgo-ws:p+q" || got.Count != largeSafeInt64+5 {
				t.Fatalf("[%s] official bridge ClientStream mismatch: %+v", codecName, got)
			}

			bs, err := ec.BidiStream(ctx)
			if err != nil {
				t.Fatalf("[%s] official bridge BidiStream failed: %v", codecName, err)
			}
			_ = bs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "hello", Count: 4}})
			item, err := bs.Recv()
			if err != nil || item.Body.(*echov1.EchoResponse).Message != "cgo-ws-bidi:hello" || item.Body.(*echov1.EchoResponse).Count != 12 {
				t.Fatalf("[%s] official bridge BidiStream item mismatch: err=%v item=%+v", codecName, err, item)
			}
			_ = bs.Send(&message.Envelope{Body: &echov1.EchoRequest{Message: "abort_with_detail"}})
			_, err = bs.Recv()
			ae := argoserr.From(err)
			if ae == nil || ae.Code != argoserr.CodeAborted || len(ae.Details) != 1 {
				t.Fatalf("[%s] expected CodeAborted with 1 Detail from connect-go server, got %+v", codecName, ae)
			}
			var unpacked wrapperspb.StringValue
			if err := protocodec.UnpackDetail(ae.Details[0], &unpacked); err != nil || unpacked.Value != "cgo-ws-detail" {
				t.Fatalf("[%s] UnpackDetail failed: val=%q err=%v", codecName, unpacked.Value, err)
			}
		}
	})
}
