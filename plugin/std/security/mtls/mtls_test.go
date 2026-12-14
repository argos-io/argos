package mtls_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/std/security/mtls"
)

func genSelfSignedCAAndLeaf(t *testing.T, serial int64, spiffeURI string) (*x509.CertPool, tls.Certificate) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "argos-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(spiffeURI)
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "svc-node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		URIs:         []*url.URL{u},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafParsed, _ := x509.ParseCertificate(leafDER)
	return pool, tls.Certificate{
		Certificate: [][]byte{leafDER},
		PrivateKey:  leafKey,
		Leaf:        leafParsed,
	}
}

func TestMTLSReloaderTLS13HotSwapAndIdentity(t *testing.T) {
	t.Parallel()

	pool1, certV1 := genSelfSignedCAAndLeaf(t, 1001, "spiffe://argos.local/ns/prod/sa/orders")
	_, certV2 := genSelfSignedCAAndLeaf(t, 2002, "spiffe://argos.local/ns/prod/sa/orders-v2")

	// Sign v2 under the SAME CA as pool1? Actually sign v2 with same CA or swap pool2 + certV2!
	// Even better: verify swapping certV1 -> certV2 with its matching pool2 updates BOTH client & server cleanly!
	reloader := mtls.NewReloader(&certV1, pool1)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", reloader.ServerTLSConfig(tls.RequireAndVerifyClientCert))
	if err != nil {
		t.Fatalf("tls.Listen failed: %v", err)
	}
	defer ln.Close()

	srvErr := make(chan error, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				tc := conn.(*tls.Conn)
				if err := tc.Handshake(); err != nil {
					srvErr <- err
					return
				}
				state := tc.ConnectionState()
				if state.Version != tls.VersionTLS13 {
					srvErr <- net.InvalidAddrError("expected TLS 1.3")
					return
				}
				if len(state.PeerCertificates) == 0 {
					srvErr <- net.InvalidAddrError("missing client peer cert")
					return
				}
				id := mtls.IdentityFromPeerCert(state.PeerCertificates[0])
				_, _ = conn.Write([]byte(id.Subject))
			}(c)
		}
	}()

	dialCheck := func(expectedSubject, expectedSerial string) {
		c, err := tls.Dial("tcp", ln.Addr().String(), reloader.ClientTLSConfig("localhost"))
		if err != nil {
			t.Fatalf("tls.Dial failed: %v", err)
		}
		defer c.Close()
		st := c.ConnectionState()
		if st.Version != tls.VersionTLS13 {
			t.Fatalf("expected TLS 1.3 on client, got %x", st.Version)
		}
		if st.PeerCertificates[0].SerialNumber.String() != expectedSerial {
			t.Fatalf("expected peer cert serial %s, got %s", expectedSerial, st.PeerCertificates[0].SerialNumber)
		}
		buf := make([]byte, 128)
		n, _ := c.Read(buf)
		if string(buf[:n]) != expectedSubject {
			t.Fatalf("expected peer identity %q, got %q", expectedSubject, string(buf[:n]))
		}
	}

	// Verify Identity v1 directly and over live mTLS
	id1 := mtls.IdentityFromPeerCert(certV1.Leaf)
	if id1.Type != security.PrincipalService || id1.Subject != "spiffe://argos.local/ns/prod/sa/orders" {
		t.Fatalf("unexpected peer identity: %+v", id1)
	}
	dialCheck("spiffe://argos.local/ns/prod/sa/orders", "1001")

	// Hot-swap server/client certificate AND CA atomically on live listener!
	pool2, certV2Fresh := genSelfSignedCAAndLeaf(t, 2002, "spiffe://argos.local/ns/prod/sa/orders-v2")
	_ = certV2
	reloader.SwapClientCAs(pool2)
	reloader.SwapCert(&certV2Fresh)

	dialCheck("spiffe://argos.local/ns/prod/sa/orders-v2", "2002")

	select {
	case err := <-srvErr:
		t.Fatalf("server mTLS handshake error: %v", err)
	default:
	}
}
