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
func (r *Reloader) ServerTLSConfig(clientAuth tls.ClientAuthType) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: clientAuth,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert := r.cert.Load()
			if cert == nil {
				return nil, errors.New(errors.CodeUnavailable, "no server TLS certificate configured")
			}
			return cert, nil
		},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{
				MinVersion: tls.VersionTLS13,
				ClientAuth: clientAuth,
				ClientCAs:  r.clientCAs.Load(),
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					cert := r.cert.Load()
					if cert == nil {
						return nil, errors.New(errors.CodeUnavailable, "no server TLS certificate configured")
					}
					return cert, nil
				},
			}, nil
		},
	}
}

// ClientTLSConfig returns a TLS 1.3+ *tls.Config wired with hot-reloaded client certs and root CAs.
func (r *Reloader) ClientTLSConfig(serverName string) *tls.Config {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
		RootCAs:    r.clientCAs.Load(),
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if cert := r.cert.Load(); cert != nil {
				return cert, nil
			}
			return &tls.Certificate{}, nil
		},
	}
	return cfg
}

// IdentityFromPeerCert maps an X.509 peer certificate (preferring SPIFFE URI SAN) to security.Identity.
func IdentityFromPeerCert(cert *x509.Certificate) *security.Identity {
	if cert == nil {
		return nil
	}
	var subject string
	for _, u := range cert.URIs {
		if strings.EqualFold(u.Scheme, "spiffe") {
			subject = u.String()
			break
		}
	}
	if subject == "" {
		subject = cert.Subject.CommonName
	}
	if subject == "" && len(cert.DNSNames) > 0 {
		subject = cert.DNSNames[0]
	}
	claims := map[string]any{}
	if cert.SerialNumber != nil {
		claims["serial"] = cert.SerialNumber.String()
	}
	if len(cert.URIs) > 0 {
		claims["uri"] = cert.URIs[0].String()
	}
	return &security.Identity{
		Subject: subject,
		Type:    security.PrincipalService,
		Claims:  claims,
	}
}
