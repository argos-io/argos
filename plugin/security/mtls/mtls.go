// Package mtls implements TLS 1.3 zero-downtime certificate hot reloading
// and peer X.509 certificate to security.Identity mapping.
package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"strings"
	"sync/atomic"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/security"
)

// Reloader holds hot-swappable TLS certificates and root/client CA pools.
type Reloader struct {
	cert      atomic.Pointer[tls.Certificate]
	clientCAs atomic.Pointer[x509.CertPool]
}

// NewReloader constructs a Reloader with optional initial leaf certificate and CA pool.
func NewReloader(cert *tls.Certificate, cas *x509.CertPool) *Reloader {
	r := &Reloader{}
	if cert != nil {
		r.cert.Store(cert)
	}
	if cas != nil {
		r.clientCAs.Store(cas)
	}
	return r
}

// SwapCert atomically replaces the active leaf certificate for new connections.
func (r *Reloader) SwapCert(cert *tls.Certificate) {
	if r != nil && cert != nil {
		r.cert.Store(cert)
	}
}

// SwapClientCAs atomically replaces the active root/client CA pool.
func (r *Reloader) SwapClientCAs(pool *x509.CertPool) {
	if r != nil && pool != nil {
		r.clientCAs.Store(pool)
	}
}

// LoadFiles reads X.509 cert/key PEM files from disk and swaps them atomically.
func (r *Reloader) LoadFiles(certFile, keyFile string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to load TLS keypair", err)
	}
	r.SwapCert(&cert)
	return nil
}

// LoadCAFile loads a PEM CA bundle file and swaps the active CA pool atomically.
func (r *Reloader) LoadCAFile(caFile string) error {
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "failed to read CA bundle", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return errors.New(errors.CodeInvalidArgument, "no valid certificates found in CA bundle")
	}
	r.SwapClientCAs(pool)
	return nil
}

// ServerTLSConfig returns a TLS 1.3+ *tls.Config wired with zero-downtime certificate reloading.
// GetConfigForClient clones the returned base config on every handshake so caller customizations
// (such as NextProtos = ["h2"], MinVersion, or CipherSuites) are preserved across rotations.
func (r *Reloader) ServerTLSConfig(clientAuth tls.ClientAuthType) *tls.Config {
	getCert := func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		cert := r.cert.Load()
		if cert == nil {
			return nil, errors.New(errors.CodeUnavailable, "no server TLS certificate configured")
		}
		return cert, nil
	}
	var base *tls.Config
	base = &tls.Config{
		MinVersion:     tls.VersionTLS13,
		ClientAuth:     clientAuth,
		GetCertificate: getCert,
	}
	base.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		cloned := base.Clone()
		cloned.ClientCAs = r.clientCAs.Load()
		cloned.GetCertificate = getCert
		cloned.GetConfigForClient = nil
		return cloned, nil
	}
	return base
}

// ClientTLSConfig returns a TLS 1.3+ *tls.Config wired with hot-reloaded client certs and root CAs.
// Server certificates are verified dynamically against the latest swapped CA pool on every handshake,
// so live *tls.Config instances held by HTTP/gRPC transports pick up CA rotations without recreation.
func (r *Reloader) ClientTLSConfig(serverName string) *tls.Config {
	var cfg *tls.Config
	cfg = &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ServerName:         serverName,
		RootCAs:            r.clientCAs.Load(),
		InsecureSkipVerify: true, // Verified strictly in VerifyConnection against dynamic r.clientCAs.Load()
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if cert := r.cert.Load(); cert != nil {
				return cert, nil
			}
			return &tls.Certificate{}, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New(errors.CodeUnauthenticated, "mtls: server presented no peer certificates")
			}
			dnsName := cs.ServerName
			if dnsName == "" {
				dnsName = serverName
			}
			if dnsName == "" {
				return errors.New(errors.CodeUnauthenticated, "mtls: missing TLS ServerName for certificate verification")
			}
			roots := r.clientCAs.Load()
			if roots == nil {
				roots = cfg.RootCAs
			}
			intermediates := x509.NewCertPool()
			for _, ic := range cs.PeerCertificates[1:] {
				intermediates.AddCert(ic)
			}
			opts := x509.VerifyOptions{
				Roots:         roots,
				DNSName:       dnsName,
				Intermediates: intermediates,
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			if cfg.Time != nil {
				opts.CurrentTime = cfg.Time()
			}
			if _, err := cs.PeerCertificates[0].Verify(opts); err != nil {
				return err
			}
			return nil
		},
	}
	return cfg
}

// IdentityFromPeerCert maps an X.509 peer certificate to security.Identity,
// prioritizing SPIFFE URI SAN -> URI SAN -> DNS SAN -> Email SAN -> Subject CommonName
// -> IP SAN -> Subject DN / SerialNumber so SAN-only certificates with empty Subjects
// always resolve a deterministic principal ID.
func IdentityFromPeerCert(cert *x509.Certificate) *security.Identity {
	if cert == nil {
		return nil
	}
	var (
		spiffeURI string
		firstURI  string
	)
	for _, u := range cert.URIs {
		if u == nil {
			continue
		}
		s := strings.TrimSpace(u.String())
		if s == "" {
			continue
		}
		if firstURI == "" {
			firstURI = s
		}
		if spiffeURI == "" && strings.EqualFold(u.Scheme, "spiffe") {
			spiffeURI = s
		}
	}

	subject := spiffeURI
	if subject == "" {
		subject = firstURI
	}
	if subject == "" {
		for _, dns := range cert.DNSNames {
			if d := strings.TrimSpace(dns); d != "" {
				subject = d
				break
			}
		}
	}
	if subject == "" {
		for _, em := range cert.EmailAddresses {
			if e := strings.TrimSpace(em); e != "" {
				subject = e
				break
			}
		}
	}
	if subject == "" {
		subject = strings.TrimSpace(cert.Subject.CommonName)
	}
	if subject == "" {
		for _, ip := range cert.IPAddresses {
			if len(ip) > 0 {
				subject = ip.String()
				break
			}
		}
	}
	if subject == "" {
		subject = strings.TrimSpace(cert.Subject.String())
	}
	if subject == "" && cert.SerialNumber != nil {
		subject = "serial:" + cert.SerialNumber.String()
	}

	claims := map[string]any{}
	if cert.SerialNumber != nil {
		claims["serial"] = cert.SerialNumber.String()
	}
	if spiffeURI != "" {
		claims["uri"] = spiffeURI
		claims["spiffe_id"] = spiffeURI
	} else if firstURI != "" {
		claims["uri"] = firstURI
	}
	if len(cert.DNSNames) > 0 && strings.TrimSpace(cert.DNSNames[0]) != "" {
		claims["dns"] = strings.TrimSpace(cert.DNSNames[0])
	}
	if len(cert.EmailAddresses) > 0 && strings.TrimSpace(cert.EmailAddresses[0]) != "" {
		claims["email"] = strings.TrimSpace(cert.EmailAddresses[0])
	}
	return &security.Identity{
		Subject: subject,
		Type:    security.PrincipalService,
		Claims:  claims,
	}
}
