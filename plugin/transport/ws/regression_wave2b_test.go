package ws_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/transport/ws"
	"github.com/coder/websocket"
)

func selfSignedMTLSTestCerts(t *testing.T) (serverTLS, clientTLS *tls.Config, wantClientCN string) {
	t.Helper()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "argos-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	makeLeaf := func(serial int64, cn string, ips []net.IP, eku []x509.ExtKeyUsage) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  eku,
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}

	srvCert := makeLeaf(2, "127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	cliCert := makeLeaf(3, "ws-client-leaf", nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	serverTLS = &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		// Deliberately leave NextProtos empty to verify WithTLSConfig clones and sets http/1.1.
	}
	clientTLS = &tls.Config{
		Certificates: []tls.Certificate{cliCert},
		RootCAs:      pool,
		NextProtos:   []string{"h2", "http/1.1"},
	}
	return serverTLS, clientTLS, "ws-client-leaf"
}

func TestWSStopAcceptKeepsActiveStreamAliveUntilClose(t *testing.T) {
	t.Parallel()

	st, err := ws.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	accepted := make(chan struct{})
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(context.Background(), func(sCtx context.Context, ps transport.PacketStream) {
			close(accepted)
			for {
				pkt, err := ps.ReadPacket(sCtx)
				if err != nil {
					return
				}
				if err := ps.WritePacket(sCtx, pkt); err != nil {
					return
				}
			}
		})
	}()

	ct := ws.NewClientTransport()
	defer ct.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{Path: "/echo"})
	if err != nil {
		t.Fatalf("OpenPacketStream: %v", err)
	}
	defer ps.Close()
	<-accepted

	if err := st.StopAccept(ctx); err != nil {
		t.Fatalf("StopAccept: %v", err)
	}
	if err := st.Ready(ctx); err == nil {
		t.Fatal("expected Ready to fail after StopAccept")
	}
	if _, err := ct.OpenPacketStream(ctx, transport.Target{Address: st.Addr()}, transport.StreamHead{Path: "/echo"}); err == nil {
		t.Fatal("expected new WebSocket upgrade to fail after StopAccept")
	}

	// Active hijacked stream must continue echoing normally until Close.
	if err := ps.WritePacket(ctx, &transport.Packet{Payload: []byte("still-alive")}); err != nil {
		t.Fatalf("WritePacket after StopAccept: %v", err)
	}
	got, err := ps.ReadPacket(ctx)
	if err != nil || string(got.Payload) != "still-alive" {
		t.Fatalf("expected active stream echo after StopAccept, got pkt=%v err=%v", got, err)
	}

	if err := st.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-srvDone; err != nil {
		t.Fatalf("ServePackets returned error after StopAccept+Close: %v", err)
	}
}

func TestWSTLSPeerCertALPNAndHTTPSOrigin(t *testing.T) {
	t.Parallel()

	srvTLS, cliTLS, wantCN := selfSignedMTLSTestCerts(t)
	st, err := ws.Listen("127.0.0.1:0", ws.WithTLSConfig(srvTLS))
	if err != nil {
		t.Fatalf("Listen TLS: %v", err)
	}
	if len(srvTLS.NextProtos) != 0 {
		t.Fatalf("WithTLSConfig mutated caller tls.Config.NextProtos: %v", srvTLS.NextProtos)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gotCN := make(chan string, 1)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, _ transport.PacketStream) {
			cert, ok := security.PeerCertFromContext(sCtx)
			if !ok || cert == nil {
				gotCN <- ""
				return
			}
			gotCN <- cert.Subject.CommonName
		})
	}()
	defer func() {
		_ = st.Close(context.Background())
		<-srvDone
	}()

	addr := st.Addr()
	// Plain http:// same-host Origin must be rejected on TLS server.
	_, resp, err := websocket.Dial(ctx, "wss://"+addr+"/origin", &websocket.DialOptions{
		HTTPClient: &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS.Clone()}},
		HTTPHeader: http.Header{"Origin": []string{"http://" + addr}},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for http:// same-host Origin on TLS server, got err=%v resp=%v", err, resp)
	}

	// https:// same-host Origin succeeds; ALPN selects http/1.1; verified client cert attached to ctx.
	ct := ws.NewClientTransport(ws.WithClientTLSConfig(cliTLS))
	defer ct.Close(context.Background())
	ps, err := ct.OpenPacketStream(ctx, transport.Target{Address: addr}, transport.StreamHead{
		Scheme:  "wss",
		Path:    "/mtls",
		Headers: message.Metadata{"origin": []string{"https://" + addr}},
	})
	if err != nil {
		t.Fatalf("OpenPacketStream wss failed: %v", err)
	}
	defer ps.Close()
	if cn := <-gotCN; cn != wantCN {
		t.Fatalf("expected PeerCert CN %q on stream context, got %q", wantCN, cn)
	}
}

func TestWSHeaderFramingReadLimitUsesDecodedPayload(t *testing.T) {
	t.Parallel()

	const limit = 64
	st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolArgosPacket), ws.WithMaxRecvMsgSize(limit))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	readRes := make(chan error, 2)
	readData := make(chan []byte, 2)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- st.ServePackets(ctx, func(sCtx context.Context, ps transport.PacketStream) {
			pkt, err := ps.ReadPacket(sCtx)
			if err != nil {
				readRes <- err
				return
			}
			readData <- pkt.Payload
			readRes <- nil
		})
	}()
	defer func() {
		_ = st.Close(context.Background())
		<-srvDone
	}()

	writeRawEnv := func(raw []byte) {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, "ws://"+st.Addr()+"/pkt", &websocket.DialOptions{
			Subprotocols: []string{ws.SubprotocolArgosPacket},
		})
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer conn.CloseNow()
		b, err := json.Marshal(map[string]any{
			"headers": map[string][]string{"x-pad": {strings.Repeat("h", 64)}},
			"payload": base64.StdEncoding.EncodeToString(raw),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
			t.Fatalf("Write: %v", err)
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Exactly limit bytes (encoded JSON+base64 is much larger than 64 bytes) MUST succeed.
	exact := []byte(strings.Repeat("a", limit))
	writeRawEnv(exact)
	if err := <-readRes; err != nil {
		t.Fatalf("expected exact %d-byte decoded payload with header framing headroom to succeed, got %v", limit, err)
	}
	if got := <-readData; len(got) != limit {
		t.Fatalf("decoded payload len=%d, want %d", len(got), limit)
	}

	// limit+1 decoded bytes MUST fail with CodeResourceExhausted.
	writeRawEnv([]byte(strings.Repeat("b", limit+1)))
	if err := <-readRes; errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected CodeResourceExhausted for %d-byte decoded payload, got %v", limit+1, err)
	}
}

func TestConnectWSDecodeResponseHardeningAndEncodeRequestSubprotocol(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// 1. EncodeRequest honors negotiated subprotocol from StreamHeadFromContext.
	proto := ws.NewConnectProtocol(ws.WithConnectCodecName("proto"))
	reg := codec.NewRegistry()
	reqCtx := transport.WithStreamHead(ctx, transport.StreamHead{
		Attrs: map[string]string{ws.AttrSubprotocol: ws.SubprotocolJSON},
	})
	pkt, err := proto.Codec().EncodeRequest(reqCtx, &message.Envelope{Body: map[string]any{"k": "v"}}, nil, reg)
	if err != nil {
		t.Fatalf("EncodeRequest with json stream head failed: %v", err)
	}
	if pkt.Attrs[ws.AttrMessageType] != ws.MessageTypeText {
		t.Fatalf("expected text frame for negotiated json subprotocol, got %q", pkt.Attrs[ws.AttrMessageType])
	}

	// 2. Reject B before M, S before M, non-text S, invalid JSON S with close code 3102,
	// and replace client headers on leading M while preserving AttrSubprotocol.
	cases := []struct {
		name   string
		frames []*transport.Packet
		want   func(t *testing.T, ps transport.PacketStream, err error)
	}{
		{
			name: "b_before_m",
			frames: []*transport.Packet{
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`B{"ok":true}`)},
			},
			want: func(t *testing.T, ps transport.PacketStream, err error) {
				if err == nil || ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
					t.Fatalf("expected error + close 3102, got err=%v code=%q", err, ps.Head().Attrs[ws.AttrCloseCode])
				}
			},
		},
		{
			name: "s_before_m",
			frames: []*transport.Packet{
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`S{}`)},
			},
			want: func(t *testing.T, ps transport.PacketStream, err error) {
				if err == nil || ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
					t.Fatalf("expected error + close 3102, got err=%v code=%q", err, ps.Head().Attrs[ws.AttrCloseCode])
				}
			},
		},
		{
			name: "s_non_text",
			frames: []*transport.Packet{
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`M[["x-srv","1"]]`)},
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeBinary}, Payload: []byte(`S{}`)},
			},
			want: func(t *testing.T, ps transport.PacketStream, err error) {
				if err == nil || ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
					t.Fatalf("expected error + close 3102, got err=%v code=%q", err, ps.Head().Attrs[ws.AttrCloseCode])
				}
			},
		},
		{
			name: "s_invalid_json",
			frames: []*transport.Packet{
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`M[["x-srv","1"]]`)},
				{Attrs: map[string]string{ws.AttrMessageType: ws.MessageTypeText}, Payload: []byte(`S{not-json`)},
			},
			want: func(t *testing.T, ps transport.PacketStream, err error) {
				if err == nil || ps.Head().Attrs[ws.AttrCloseCode] != "3102" {
					t.Fatalf("expected error + close 3102, got err=%v code=%q", err, ps.Head().Attrs[ws.AttrCloseCode])
				}
				if ps.Head().Headers.Get("x-client-only") != "" || ps.Head().Headers.Get("x-srv") != "1" {
					t.Fatalf("expected leading M to replace headers, got %+v", ps.Head().Headers)
				}
				if ps.Head().Attrs[ws.AttrSubprotocol] != ws.SubprotocolJSON {
					t.Fatalf("expected AttrSubprotocol preserved, got %q", ps.Head().Attrs[ws.AttrSubprotocol])
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			subCtx, subCancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer subCancel()
			st, err := ws.Listen("127.0.0.1:0", ws.WithSubprotocols(ws.SubprotocolJSON))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close(context.Background())
			go func() {
				_ = st.ServePackets(subCtx, func(sCtx context.Context, ps transport.PacketStream) {
					_, _ = ps.ReadPacket(sCtx) // client M[]
					for _, f := range tc.frames {
						_ = ps.WritePacket(sCtx, f)
					}
					_, _ = ps.ReadPacket(sCtx)
				})
			}()

			ct := ws.NewClientTransport()
			defer ct.Close(context.Background())
			ps, err := ct.OpenPacketStream(subCtx, transport.Target{Address: st.Addr()}, transport.StreamHead{
				Path:    "/svc/Bidi",
				Headers: message.Metadata{"x-client-only": []string{"stale"}},
				Attrs:   map[string]string{ws.AttrSubprotocol: ws.SubprotocolJSON},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ps.Close()
			_, _ = proto.Handshaker().ClientHandshake(subCtx, ps)
			first, err := ps.ReadPacket(subCtx)
			if err != nil {
				t.Fatal(err)
			}
			_, decErr := proto.Codec().DecodeResponse(subCtx, ps, first, nil, proto.CodecRegistry())
			tc.want(t, ps, decErr)
		})
	}
}
