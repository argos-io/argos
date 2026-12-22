package mtls_test

import (
	"context"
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

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/mtls"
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
	srvCfg := reloader.ServerTLSConfig(tls.RequireAndVerifyClientCert)
	srvCfg.NextProtos = []string{"h2", "http/1.1"}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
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
				if state.NegotiatedProtocol != "h2" {
					srvErr <- net.InvalidAddrError("expected ALPN h2 preserved by GetConfigForClient, got " + state.NegotiatedProtocol)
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

	// Construct ONE live client *tls.Config upfront to prove dynamic CA rotation works without recreating it!
	liveClientCfg := reloader.ClientTLSConfig("localhost")
	liveClientCfg.NextProtos = []string{"h2"}

	dialCheck := func(expectedSubject, expectedSerial string) {
		c, err := tls.Dial("tcp", ln.Addr().String(), liveClientCfg)
		if err != nil {
			t.Fatalf("tls.Dial failed: %v", err)
		}
		defer c.Close()
		st := c.ConnectionState()
		if st.Version != tls.VersionTLS13 {
			t.Fatalf("expected TLS 1.3 on client, got %x", st.Version)
		}
		if st.NegotiatedProtocol != "h2" {
			t.Fatalf("expected ALPN h2 on client, got %q", st.NegotiatedProtocol)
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

	// Hot-swap server/client certificate AND CA atomically on live listener AND live client *tls.Config!
	pool2, certV2Fresh := genSelfSignedCAAndLeaf(t, 2002, "spiffe://argos.local/ns/prod/sa/orders-v2")
	_ = certV2
	reloader.SwapClientCAs(pool2)
	reloader.SwapCert(&certV2Fresh)

	dialCheck("spiffe://argos.local/ns/prod/sa/orders-v2", "2002")

	// A stale client pinned ONLY to pool1 must fail verification against pool2's server cert.
	staleReloader := mtls.NewReloader(&certV2Fresh, pool1)
	if c, err := tls.Dial("tcp", ln.Addr().String(), staleReloader.ClientTLSConfig("localhost")); err == nil {
		_ = c.Close()
		t.Fatal("expected dial with unrotated CA pool1 to fail against pool2 server cert")
	}
	// Drain expected server handshake error from the rejected dial.
	select {
	case <-srvErr:
	default:
	}
}

func TestIdentityFromPeerCertSANPriorityAndEmptySubject(t *testing.T) {
	t.Parallel()

	crlURI, _ := url.Parse("https://ca.argos.local/crl")
	spiffeURI, _ := url.Parse("spiffe://argos.local/ns/core/sa/billing")

	// 1. SPIFFE URI wins even when not URIs[0] and populates claims["uri"] with SPIFFE ID.
	idSpiffe := mtls.IdentityFromPeerCert(&x509.Certificate{
		SerialNumber:   big.NewInt(77),
		URIs:           []*url.URL{nil, crlURI, spiffeURI},
		DNSNames:       []string{"billing.argos.local"},
		EmailAddresses: []string{"billing@argos.local"},
	})
	if idSpiffe.Subject != spiffeURI.String() || idSpiffe.Claims["uri"] != spiffeURI.String() {
		t.Fatalf("expected SPIFFE URI subject and claim, got %+v", idSpiffe)
	}

	// 2. Empty Subject with DNS SAN -> DNS SAN wins.
	idDNS := mtls.IdentityFromPeerCert(&x509.Certificate{
		SerialNumber:   big.NewInt(78),
		DNSNames:       []string{"orders.prod.svc"},
		EmailAddresses: []string{"orders@argos.local"},
	})
	if idDNS.Subject != "orders.prod.svc" {
		t.Fatalf("expected DNS SAN subject, got %+v", idDNS)
	}

	// 3. Empty Subject with Email SAN -> Email SAN wins.
	idEmail := mtls.IdentityFromPeerCert(&x509.Certificate{
		SerialNumber:   big.NewInt(79),
		EmailAddresses: []string{"ops@argos.local"},
	})
	if idEmail.Subject != "ops@argos.local" {
		t.Fatalf("expected Email SAN subject, got %+v", idEmail)
	}

	// 4. Subject CommonName fallback when no SANs exist.
	idCN := mtls.IdentityFromPeerCert(&x509.Certificate{
		SerialNumber: big.NewInt(80),
		Subject:      pkix.Name{CommonName: "legacy-cn"},
	})
	if idCN.Subject != "legacy-cn" {
		t.Fatalf("expected CN fallback, got %+v", idCN)
	}
}

func TestMTLSDescriptorServerInterceptorAndEmptyServerName(t *testing.T) {
	t.Parallel()

	pool, leaf := genSelfSignedCAAndLeaf(t, 3003, "spiffe://argos.local/ns/prod/sa/worker")

	// 1. Descriptor matches security/mtls convention and provides ServerInterceptor.
	desc := mtls.Descriptor()
	if desc.Ref.Kind != plugin.KindSecurity || desc.Ref.Name != "mtls" {
		t.Fatalf("unexpected mtls Descriptor Ref: %+v", desc.Ref)
	}
	inst, err := desc.New(t.Context(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	specs := inst.(plugin.FilterProvider).Filters()
	if len(specs) != 1 || specs[0].Priority != pipeline.PriorityAuthN {
		t.Fatalf("unexpected mtls FilterSpecs: %+v", specs)
	}

	h := specs[0].Interceptor.WrapUnary(func(ctx context.Context, _ *message.Envelope) (*message.Envelope, error) {
		id, ok := security.IdentityFromContext(ctx)
		if !ok {
			t.Fatal("expected Identity populated from PeerCertFromContext")
		}
		return &message.Envelope{Body: id}, nil
	})
	if _, err := h(t.Context(), &message.Envelope{}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated when peer cert missing, got %v", err)
	}
	resp, err := h(security.WithPeerCert(t.Context(), leaf.Leaf), &message.Envelope{})
	if err != nil {
		t.Fatalf("expected authenticated call with peer cert, got %v", err)
	}
	id := resp.Body.(*security.Identity)
	if id.Type != security.PrincipalService || id.Subject != "spiffe://argos.local/ns/prod/sa/worker" {
		t.Fatalf("unexpected identity from ServerInterceptor: %+v", id)
	}

	// 2. ClientTLSConfig("") verifies chain on IP target without missing DNSName error.
	reloader := mtls.NewReloader(&leaf, pool)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", reloader.ServerTLSConfig(tls.NoClientCert))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	conn, err := tls.Dial("tcp", ln.Addr().String(), reloader.ClientTLSConfig(""))
	if err != nil {
		t.Fatalf("expected empty serverName on trusted IP target to succeed, got %v", err)
	}
	_ = conn.Close()
}
