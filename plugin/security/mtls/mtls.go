// Package mtls implements TLS 1.3 zero-downtime certificate hot reloading
// and peer X.509 certificate to security.Identity mapping.
package mtls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"strings"
	"sync/atomic"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
)

// Descriptor returns the immutable plugin Descriptor for mTLS peer-certificate authentication.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindSecurity, Name: "mtls"},
		Version:      "0.1.0",
		Description:  "TLS 1.3 mTLS peer certificate identity extractor and certificate hot reloader",
		ConfigPrefix: "security.mtls",
		New: func(_ context.Context, _ config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return &mtlsPlugin{}, nil
		},
	}
}

type mtlsPlugin struct{}

var (
	_ plugin.FilterProvider = (*mtlsPlugin)(nil)
	_ plugin.FilterFactory  = (*mtlsPlugin)(nil)
)

// Filters implements plugin.FilterProvider on StageServer and StagePeerInbound at PriorityAuthN.
func (*mtlsPlugin) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "mtls",
			Plugin:      "security/mtls",
			Priority:    pipeline.PriorityAuthN,
			Stages:      []pipeline.Stage{pipeline.StageServer, pipeline.StagePeerInbound},
			Interceptor: ServerInterceptor(),
		},
	}
}

// NewFilter implements plugin.FilterFactory.
func (*mtlsPlugin) NewFilter(_ context.Context, _ config.Decoder) (pipeline.Interceptor, error) {
	return ServerInterceptor(), nil
}

// ServerInterceptor reads the verified TLS peer leaf certificate from
// security.PeerCertFromContext(ctx), maps it via IdentityFromPeerCert
// (PrincipalService with SPIFFE URI / URI / DNS / Email / CN / IP SAN priority),
// and injects the resulting *security.Identity into ctx (and Stream.Context).
func ServerInterceptor() pipeline.Interceptor {
	authenticate := func(ctx context.Context) (context.Context, error) {
		cert, ok := security.PeerCertFromContext(ctx)
		if !ok || cert == nil {
			return nil, errors.New(errors.CodeUnauthenticated, "mtls: missing peer TLS certificate").
				WithDomain(errors.DomainFramework)
		}
		id := IdentityFromPeerCert(cert)
		if id == nil {
			return nil, errors.New(errors.CodeUnauthenticated, "mtls: unable to derive identity from peer TLS certificate").
				WithDomain(errors.DomainFramework)
		}
		return security.WithIdentity(ctx, id), nil
	}

	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				idCtx, err := authenticate(ctx)
				if err != nil {
					return nil, err
				}
				return next(idCtx, req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				idCtx, err := authenticate(ctx)
				if err != nil {
					return err
				}
				if s != nil {
					s = pipeline.WithStreamContext(s, idCtx)
				}
				return next(idCtx, s)
			}
		},
	}
}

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
// When serverName is omitted on IP targets (where TLS omits SNI), certificate chain verification
// still runs strictly against the dynamic CA pool without failing with a missing DNSName error;
// explicit DNS names and IP literals (including bracketed IPv6) are verified against SANs.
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
			target := strings.TrimSpace(cs.ServerName)
			if target == "" {
				target = strings.TrimSpace(serverName)
			}
			if trimmed := strings.Trim(target, "[]"); net.ParseIP(trimmed) != nil {
				target = trimmed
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
				DNSName:       target,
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
