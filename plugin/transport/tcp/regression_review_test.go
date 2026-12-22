package tcptransport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	stderrors "errors"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/codec/binary"
)

type pipeListener struct{ ch chan net.Conn }

func (l *pipeListener) Accept() (net.Conn, error) {
	c, ok := <-l.ch
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l *pipeListener) Close() error {
	select {
	case <-l.ch:
	default:
		close(l.ch)
	}
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestIdleTCPDrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tr := newServerTransport("argos-bin")
		l := &pipeListener{ch: make(chan net.Conn)}
		tr.listener = l
		srv := server.New(server.WithTransports(tr), server.WithProtocols(binary.NewProtocol()))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go srv.Serve(ctx)
		a, b := net.Pipe()
		defer b.Close()
		l.ch <- a
		synctest.Wait()
		d, dc := context.WithTimeout(t.Context(), time.Minute)
		defer dc()
		now := time.Now()
		err := srv.Drain(d)
		if err != nil || time.Since(now) != 0 {
			t.Fatalf("idle drain time=%v error=%v", time.Since(now), err)
		}
	})
}

type flakyListener struct {
	calls atomic.Int32
	conn  chan net.Conn
	done  chan struct{}
}

func (l *flakyListener) Accept() (net.Conn, error) {
	n := l.calls.Add(1)
	switch n {
	case 1, 2:
		return nil, stderrors.New("temporary EMFILE")
	case 3:
		return <-l.conn, nil
	case 4:
		return nil, stderrors.New("temporary EMFILE again")
	default:
		<-l.done
		return nil, net.ErrClosed
	}
}

func (l *flakyListener) Close() error {
	select {
	case <-l.done:
	default:
		close(l.done)
	}
	return nil
}

func (l *flakyListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestTCPAcceptBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tr := newServerTransport("tcp")
		fl := &flakyListener{conn: make(chan net.Conn, 1), done: make(chan struct{})}
		tr.listener = fl

		a, b := net.Pipe()
		defer b.Close()
		fl.conn <- a

		start := time.Now()
		gotConn := make(chan time.Duration, 1)
		serveDone := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			serveDone <- tr.Serve(ctx, func(_ context.Context, bs transport.ByteStream) {
				gotConn <- time.Since(start)
				_ = bs.Close()
			})
		}()

		// 1st error -> 5ms, 2nd error -> 10ms => conn accepted at 15ms.
		time.Sleep(15 * time.Millisecond)
		synctest.Wait()
		select {
		case d := <-gotConn:
			if d != 15*time.Millisecond {
				t.Fatalf("expected backoff 15ms (5ms+10ms), got %v", d)
			}
		default:
			t.Fatalf("expected conn accepted after 15ms")
		}

		// After successful accept, backoff resets to 5ms on the 4th call error.
		time.Sleep(5 * time.Millisecond)
		synctest.Wait()
		if calls := fl.calls.Load(); calls < 5 {
			t.Fatalf("expected backoff reset to 5ms so call 5 runs, got calls=%d", calls)
		}
		cancel()
		if err := <-serveDone; err != nil {
			t.Fatalf("Serve: %v", err)
		}
	})
}

func TestTCPTLSPeerCert(t *testing.T) {
	t.Parallel()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey CA: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tcp-ca"},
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

	makeCert := func(cn string, eku x509.ExtKeyUsage, ips []net.IP) tls.Certificate {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("GenerateKey: %v", err)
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
			t.Fatalf("CreateCertificate: %v", err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tlsLn := tls.NewListener(rawLn, &tls.Config{
		Certificates: []tls.Certificate{makeCert("127.0.0.1", x509.ExtKeyUsageServerAuth, []net.IP{net.ParseIP("127.0.0.1")})},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})
	tr := newServerTransport("tcp")
	tr.listener = tlsLn

	gotCN := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = tr.Serve(ctx, func(sCtx context.Context, bs transport.ByteStream) {
			defer bs.Close()
			c1, ok1 := security.PeerCertFromContext(sCtx)
			c2, ok2 := security.PeerCertFromContext(bs.Context())
			if !ok1 || !ok2 || c1.Subject.CommonName != c2.Subject.CommonName {
				gotCN <- ""
				return
			}
			gotCN <- c1.Subject.CommonName
		})
	}()
	defer tr.Close(context.Background())

	conn, err := tls.Dial("tcp", rawLn.Addr().String(), &tls.Config{
		Certificates: []tls.Certificate{makeCert("tcp-client", x509.ExtKeyUsageClientAuth, nil)},
		RootCAs:      pool,
	})
	if err != nil {
		t.Fatalf("tls.Dial: %v", err)
	}
	defer conn.Close()
	if cn := <-gotCN; cn != "tcp-client" {
		t.Fatalf("expected peer cert CN tcp-client, got %q", cn)
	}
}
