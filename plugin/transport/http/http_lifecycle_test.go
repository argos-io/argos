package httptransport_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/transport"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

// TestServerCloseBoundedWithStreamingHandler verifies Close does not hang
// forever on a long-lived streaming handler: once ctx expires, handler
// contexts are cancelled and connections force-closed.
func TestServerCloseBoundedWithStreamingHandler(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	entered := make(chan struct{})
	handlerDone := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), func(ctx context.Context, bs transport.ByteStream) {
			defer close(handlerDone)
			_ = bs.WriteHead(ctx, transport.StreamHead{})
			_ = bs.Flush()
			close(entered)
			<-ctx.Done() // streaming handler that only stops on cancellation
		})
	}()

	cli := httptransport.NewClientTransport()
	defer cli.Close(context.Background())
	cs, err := cli.OpenByteStream(t.Context(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/stream"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	_ = cs.Head()
	<-entered

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.Close(expired); err == nil {
		t.Fatalf("Close with expired ctx and active stream: want error, got nil")
	}
	<-handlerDone
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve: %v", err)
	}
}

// TestClientCloseDoesNotBlockOnUnresponsiveServer verifies Close aborts a
// round trip whose response headers never arrive.
func TestClientCloseDoesNotBlockOnUnresponsiveServer(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{}, 1)
	go func() {
		_ = srv.Serve(ctx, func(hctx context.Context, bs transport.ByteStream) {
			entered <- struct{}{}
			<-hctx.Done() // never writes a response head
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer cli.Close(context.Background())

	// 1. Open POST without CloseWrite
	cs, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Path: "/hang"})
	if err != nil {
		t.Fatalf("OpenByteStream POST: %v", err)
	}
	_, _ = cs.Writer().Write([]byte("x"))
	<-entered
	if err := cs.Close(); err != nil {
		t.Fatalf("Close POST: %v", err)
	}

	// 2. GET (pw == nil) with context.Background() must not hang in Close
	csGet, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/hang-get"})
	if err != nil {
		t.Fatalf("OpenByteStream GET: %v", err)
	}
	<-entered
	if err := csGet.Close(); err != nil {
		t.Fatalf("Close GET: %v", err)
	}

	// 3. POST after CloseWrite (writeClosed == true) with context.Background() must not hang in Close
	csCW, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Path: "/hang-cw"})
	if err != nil {
		t.Fatalf("OpenByteStream CloseWrite: %v", err)
	}
	_, _ = csCW.Writer().Write([]byte("x"))
	_ = csCW.CloseWrite()
	<-entered
	if err := csCW.Close(); err != nil {
		t.Fatalf("Close after CloseWrite: %v", err)
	}
}

func TestEarlyResponseObserverAndStatusAttrFallback(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = srv.Serve(ctx, func(hctx context.Context, bs transport.ByteStream) {
			_ = bs.WriteHead(hctx, transport.StreamHead{
				Attrs: map[string]string{"status": "418"},
			})
			_ = bs.Flush()
			_, _ = io.Copy(io.Discard, bs.Reader())
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer cli.Close(context.Background())
	cs, err := cli.OpenByteStream(ctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{Path: "/teapot"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()

	ero, ok := cs.(transport.EarlyResponseObserver)
	if !ok {
		t.Fatalf("expected httpClientByteStream to implement EarlyResponseObserver")
	}
	if head := cs.Head(); head.Attrs["http.status"] != "418" {
		t.Fatalf("expected status fallback 418, got %+v", head.Attrs)
	}
	if !ero.ResponseReady() {
		t.Fatalf("expected ResponseReady() == true after response headers arrived")
	}
	_ = cs.CloseWrite()
}

// TestClientContextCancelNotRetryableUnavailable verifies caller cancellation
// surfaces as CodeCanceled rather than a retryable Unavailable outage.
func TestClientContextCancelNotRetryableUnavailable(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	sctx, scancel := context.WithCancel(t.Context())
	defer scancel()
	entered := make(chan struct{}, 1)
	go func() {
		_ = srv.Serve(sctx, func(hctx context.Context, bs transport.ByteStream) {
			entered <- struct{}{}
			<-hctx.Done()
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport()
	defer cli.Close(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cs, err := cli.OpenByteStream(ctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/hang"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	<-entered
	cancel()
	_, err = cs.Reader().Read(make([]byte, 1))
	ae := errors.From(err)
	if ae == nil || ae.Code != errors.CodeCanceled || ae.Retryable {
		t.Fatalf("want non-retryable CodeCanceled, got %v", err)
	}
}

// TestTLSListenerAdvertisesH2 verifies ALPN offers h2 so HTTP/2 (and gRPC)
// works over TLS.
func TestTLSListenerAdvertisesH2(t *testing.T) {
	t.Parallel()
	cert := selfSignedCert(t)
	srv, err := httptransport.Listen("127.0.0.1:0", httptransport.WithTLS(&tls.Config{Certificates: []tls.Certificate{cert}}))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = srv.Serve(ctx, func(hctx context.Context, bs transport.ByteStream) {
			_ = bs.WriteHead(hctx, transport.StreamHead{})
			_, _ = bs.Writer().Write([]byte(bs.Head().Attrs["proto"]))
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport(httptransport.WithClientTLS(&tls.Config{InsecureSkipVerify: true})) //nolint:gosec // self-signed test cert
	defer cli.Close(context.Background())
	cs, err := cli.OpenByteStream(t.Context(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	body, err := io.ReadAll(cs.Reader())
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(body) != "HTTP/2.0" {
		t.Fatalf("want HTTP/2.0 over TLS, got %q", body)
	}
}

func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Unix(0, 0),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// TestClientTransportCloseCancelsInFlight verifies ClientTransport.Close
// aborts in-flight requests (readers observe CANCELED) and rejects new streams.
func TestClientTransportCloseCancelsInFlight(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	sctx, scancel := context.WithCancel(t.Context())
	defer scancel()
	entered := make(chan struct{}, 1)
	go func() {
		_ = srv.Serve(sctx, func(hctx context.Context, bs transport.ByteStream) {
			entered <- struct{}{}
			<-hctx.Done()
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport()
	cs, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/hang"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	<-entered
	readErr := make(chan error, 1)
	go func() {
		_, err := cs.Reader().Read(make([]byte, 1))
		readErr <- err
	}()
	if err := cli.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-readErr; errors.CodeOf(err) != errors.CodeCanceled {
		t.Fatalf("want CodeCanceled after transport Close, got %v", err)
	}
	if _, err := cli.OpenByteStream(context.Background(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET"}); errors.CodeOf(err) != errors.CodeFailedPrecondition {
		t.Fatalf("want FailedPrecondition opening on closed transport, got %v", err)
	}
	if err := cli.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestServerStopAcceptDrainsInFlight(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(context.Background(), func(ctx context.Context, bs transport.ByteStream) {
			close(entered)
			<-release
			_ = bs.WriteHead(ctx, transport.StreamHead{})
			_, _ = bs.Writer().Write([]byte("drained"))
		})
	}()

	cli := httptransport.NewClientTransport()
	defer cli.Close(context.Background())
	cs, err := cli.OpenByteStream(t.Context(), transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/work"})
	if err != nil {
		t.Fatalf("OpenByteStream: %v", err)
	}
	defer cs.Close()
	<-entered

	var stopper transport.AcceptStopper = srv
	if err := stopper.StopAccept(t.Context()); err != nil {
		t.Fatalf("StopAccept: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve after StopAccept: %v", err)
	}
	// New connections must fail after StopAccept.
	conn, dialErr := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected dial after StopAccept to fail")
	}

	close(release)
	body, err := io.ReadAll(cs.Reader())
	if err != nil || string(body) != "drained" {
		t.Fatalf("in-flight request failed: body=%q err=%v", body, err)
	}
	if err := srv.Close(t.Context()); err != nil {
		t.Fatalf("Close after StopAccept: %v", err)
	}
	if err := srv.Close(t.Context()); err != nil {
		t.Fatalf("idempotent second Close: %v", err)
	}
}

func TestServerHeadCloneTrailersHostRedirectAndPipeUnblock(t *testing.T) {
	t.Parallel()
	srv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	sctx, scancel := context.WithCancel(t.Context())
	defer scancel()
	go func() {
		_ = srv.Serve(sctx, func(hctx context.Context, bs transport.ByteStream) {
			h := bs.Head()
			h.Headers.Set("x-mutated", "yes")
			h.Attrs["proto"] = "tampered"
			if bs.Head().Headers.Get("x-mutated") != "" || bs.Head().Attrs["proto"] == "tampered" {
				t.Errorf("Head() did not return a defensive clone")
			}
			// Trailers before reading body to EOF must not race and must not crash.
			_ = bs.Trailers()
			switch h.Path {
			case "/trailers-only":
				// WriteTrailers before WriteHead must emit trailers and flush.
				if err := bs.WriteTrailers(message.Metadata{"grpc-status": []string{"0"}, "grpc-message": []string{"ok"}}); err != nil {
					t.Errorf("WriteTrailers before WriteHead: %v", err)
				}
			case "/redirect":
				_ = bs.WriteHead(hctx, transport.StreamHead{
					Headers: message.Metadata{"location": []string{"/other"}},
					Attrs:   map[string]string{"http.status": "302"},
				})
			case "/host":
				_, _ = io.Copy(io.Discard, bs.Reader())
				_, _ = bs.Writer().Write([]byte(bs.Head().Headers.Get("host")))
			default:
				_, _ = io.Copy(io.Discard, bs.Reader())
				_ = bs.WriteHead(hctx, transport.StreamHead{Attrs: map[string]string{"http.status": "200"}})
				_, _ = bs.Writer().Write([]byte("ok"))
				if err := bs.WriteTrailers(message.Metadata{"x-srv-trl": []string{"yes"}}); err != nil {
					t.Errorf("WriteTrailers after WriteHead: %v", err)
				}
			}
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport(httptransport.WithForceH2C(true))
	defer cli.Close(context.Background())

	// 1. WriteTrailers before WriteHead + client Trailers must not merge outTrl.
	cs, err := cli.OpenByteStream(sctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "POST", Path: "/trailers-only"})
	if err != nil {
		t.Fatalf("OpenByteStream trailers-only: %v", err)
	}
	_ = cs.WriteTrailers(message.Metadata{"x-out-leak": []string{"secret"}})
	_ = cs.CloseWrite()
	if _, err := io.ReadAll(cs.Reader()); err != nil {
		t.Fatalf("ReadAll trailers-only: %v", err)
	}
	trl := cs.Trailers()
	if trl.Get("grpc-status") != "0" || trl.Get("grpc-message") != "ok" {
		t.Fatalf("expected server trailers, got %+v", trl)
	}
	if trl.Get("x-out-leak") != "" {
		t.Fatalf("outbound client trailers leaked into Trailers(): %+v", trl)
	}
	_ = cs.Close()

	// 2. CheckRedirect returns 302 directly without following.
	csRedir, err := cli.OpenByteStream(sctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/redirect"})
	if err != nil {
		t.Fatalf("OpenByteStream redirect: %v", err)
	}
	if status := csRedir.Head().Attrs["http.status"]; status != "302" {
		t.Fatalf("expected 302 without redirect follow, got %q", status)
	}
	_ = csRedir.Close()

	// 3. :authority propagates to req.Host.
	csHost, err := cli.OpenByteStream(sctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{
		Method:  "POST",
		Path:    "/host",
		Headers: message.Metadata{":authority": []string{"custom.example:8443"}},
	})
	if err != nil {
		t.Fatalf("OpenByteStream host: %v", err)
	}
	_ = csHost.CloseWrite()
	hostBody, err := io.ReadAll(csHost.Reader())
	if err != nil || string(hostBody) != "custom.example:8443" {
		t.Fatalf("expected propagated :authority host, got %q err=%v", hostBody, err)
	}
	_ = csHost.Close()

	// 4. Failed Do unblocks Writer().Write(...) via pr.CloseWithError.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()
	csFail, err := cli.OpenByteStream(sctx, transport.Target{Address: deadAddr}, transport.StreamHead{Method: "POST", Path: "/fail"})
	if err != nil {
		t.Fatalf("OpenByteStream dead: %v", err)
	}
	defer csFail.Close()
	_, wErr := csFail.Writer().Write([]byte("trigger-unblock"))
	if errors.CodeOf(wErr) != errors.CodeUnavailable {
		t.Fatalf("expected CodeUnavailable from unblocked pipe write, got %v", wErr)
	}
}

func TestHTTPMTLSPeerCertAttached(t *testing.T) {
	t.Parallel()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey CA: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Unix(0, 0),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CreateCertificate CA: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("ParseCertificate CA: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	makeSignedCert := func(cn string, eku x509.ExtKeyUsage, ips []net.IP) tls.Certificate {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("GenerateKey %s: %v", cn, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: cn},
			IPAddresses:  ips,
			NotBefore:    time.Unix(0, 0),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatalf("CreateCertificate %s: %v", cn, err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
	}

	srvCert := makeSignedCert("127.0.0.1", x509.ExtKeyUsageServerAuth, []net.IP{net.ParseIP("127.0.0.1")})
	cliCert := makeSignedCert("client-spiffe", x509.ExtKeyUsageClientAuth, nil)

	srv, err := httptransport.Listen("127.0.0.1:0", httptransport.WithTLS(&tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	}))
	if err != nil {
		t.Fatalf("Listen mTLS: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = srv.Serve(ctx, func(hctx context.Context, bs transport.ByteStream) {
			certCtx, ok1 := security.PeerCertFromContext(hctx)
			certBS, ok2 := security.PeerCertFromContext(bs.Context())
			if !ok1 || !ok2 || certCtx.Subject.CommonName != "client-spiffe" || certBS.Subject.CommonName != "client-spiffe" {
				t.Errorf("missing or wrong peer cert: ok1=%v ok2=%v", ok1, ok2)
				return
			}
			_, _ = bs.Writer().Write([]byte(certCtx.Subject.CommonName))
		})
	}()
	defer srv.Close(context.Background())

	cli := httptransport.NewClientTransport(httptransport.WithClientTLS(&tls.Config{
		Certificates: []tls.Certificate{cliCert},
		RootCAs:      pool,
	}))
	defer cli.Close(context.Background())
	cs, err := cli.OpenByteStream(ctx, transport.Target{Address: srv.Addr()}, transport.StreamHead{Method: "GET", Path: "/mtls"})
	if err != nil {
		t.Fatalf("OpenByteStream mTLS: %v", err)
	}
	defer cs.Close()
	body, err := io.ReadAll(cs.Reader())
	if err != nil || string(body) != "client-spiffe" {
		t.Fatalf("mTLS body=%q err=%v", body, err)
	}
}
