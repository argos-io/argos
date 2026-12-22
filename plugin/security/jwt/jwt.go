// Package jwt implements JWT/JWS verification with static keys and RFC 7517 JWKS
// endpoint key rotation, RFC 8693 actor delegation mapping, and server Filter/Interceptor injection.
package jwt

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	jwtlib "github.com/golang-jwt/jwt/v5"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
)

const (
	defaultHeaderName = "authorization"
	defaultJWKSTTL    = 5 * time.Minute
	// defaultRefreshCooldown is the minimum spacing between JWKS fetches triggered by tokens
	// carrying an unknown kid while the cached key set is still fresh. It bounds how often
	// attacker-chosen kids can make the authenticator hit the identity provider.
	defaultRefreshCooldown = 10 * time.Second
	// defaultFailureBackoff / defaultFailureBackoffMax bound the exponential negative-cache
	// delay applied after failed JWKS refreshes so an outage is not amplified by per-request fetches.
	defaultFailureBackoff    = 1 * time.Second
	defaultFailureBackoffMax = 1 * time.Minute
	maxJWKSBodyBytes         = 4 << 20
	// DefaultMaxTokenBytes caps raw inbound JWT string length (16 KiB) before parsing.
	DefaultMaxTokenBytes = 16 << 10
	// DelegationHeader is stripped from inbound metadata unless matched by verified JWT delegation.
	DelegationHeader = "x-delegated-by"
	minRSABits       = 2048
)

var defaultAllowedAlgs = []string{
	"RS256", "RS384", "RS512",
	"ES256", "ES384", "ES512",
	"PS256", "PS384", "PS512",
	"EdDSA",
}

// Descriptor returns the immutable plugin Descriptor for JWT authentication.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindSecurity, Name: "jwt"},
		Version:      "0.1.0",
		Description:  "Stateless JWT authenticator supporting static keys, RFC 7517 JWKS rotation, and RFC 8693 agent delegation",
		ConfigPrefix: "security.jwt",
		New: func(ctx context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return NewFromConfig(ctx, cfg)
		},
	}
}

// Option configures a JWT Authenticator.
type Option func(*Authenticator)

// WithHeaderName customizes the incoming metadata header name inspected for JWTs (default: authorization).
func WithHeaderName(name string) Option {
	return func(a *Authenticator) {
		if h := strings.ToLower(strings.TrimSpace(name)); h != "" {
			a.headerName = h
		}
	}
}

// WithStaticKey registers a verification key under kid (use "" for tokens without a kid header).
// A []byte key is treated as an HMAC secret and requires an HS* algorithm in WithAllowedAlgs.
func WithStaticKey(kid string, key any) Option {
	return func(a *Authenticator) {
		if key == nil {
			return
		}
		if a.staticKeys == nil {
			a.staticKeys = make(map[string]any)
		}
		a.staticKeys[kid] = key
	}
}

// WithStaticKeys registers multiple verification keys keyed by kid.
func WithStaticKeys(keys map[string]any) Option {
	return func(a *Authenticator) {
		if len(keys) == 0 {
			return
		}
		if a.staticKeys == nil {
			a.staticKeys = make(map[string]any, len(keys))
		}
		for k, v := range keys {
			if v != nil {
				a.staticKeys[k] = v
			}
		}
	}
}

// WithJWKSURL configures an RFC 7517 JWKS endpoint for dynamic public key lookup and rotation.
func WithJWKSURL(rawURL string) Option {
	return func(a *Authenticator) {
		a.jwksURL = strings.TrimSpace(rawURL)
	}
}

// WithJWKSTTL sets how long fetched JWKS entries remain fresh before background/on-demand refresh.
func WithJWKSTTL(ttl time.Duration) Option {
	return func(a *Authenticator) {
		if ttl > 0 {
			a.jwksTTL = ttl
		}
	}
}

// WithJWKSRefreshCooldown sets the minimum delay between JWKS fetches forced by unknown kid
// misses while the cached key set is still fresh (default 10s; config key jwks_refresh_cooldown).
func WithJWKSRefreshCooldown(d time.Duration) Option {
	return func(a *Authenticator) {
		if d >= 0 {
			a.refreshCooldown = d
		}
	}
}

// WithJWKSFailureBackoff configures the negative-cache delay applied after failed JWKS refreshes.
// The delay starts at base and doubles per consecutive failure up to max (defaults 1s / 1m;
// config keys jwks_failure_backoff / jwks_failure_backoff_max). While backing off, previously
// cached keys keep being served (stale-if-error) and no request triggers a new fetch.
func WithJWKSFailureBackoff(base, max time.Duration) Option {
	return func(a *Authenticator) {
		if base >= 0 {
			a.failureBackoff = base
		}
		if max >= 0 {
			a.failureBackoffMax = max
		}
	}
}

// WithHTTPClient overrides the HTTP client used to fetch JWKS documents.
func WithHTTPClient(c *http.Client) Option {
	return func(a *Authenticator) {
		if c != nil {
			a.httpClient = c
			a.ownsHTTPClient = false
		}
	}
}

// WithProxy configures an explicit proxy selector for the default JWKS HTTP transport.
// By default no proxy is used (HTTP_PROXY/HTTPS_PROXY environment variables are never read).
func WithProxy(fn func(*http.Request) (*url.URL, error)) Option {
	return func(a *Authenticator) {
		a.proxy = fn
	}
}

// WithMaxTokenBytes sets the maximum permitted raw JWT string size in bytes (default 16 KiB).
func WithMaxTokenBytes(n int) Option {
	return func(a *Authenticator) {
		if n > 0 {
			a.maxTokenBytes = n
		}
	}
}

// WithAllowedAlgs restricts accepted JWS signing algorithms (explicitly blocks "none" and unapproved algs).
func WithAllowedAlgs(algs ...string) Option {
	return func(a *Authenticator) {
		filtered := make([]string, 0, len(algs))
		for _, alg := range algs {
			alg = strings.TrimSpace(alg)
			if alg != "" && !strings.EqualFold(alg, "none") {
				filtered = append(filtered, alg)
			}
		}
		a.allowedAlgs = filtered
	}
}

// WithIssuer requires the "iss" claim to match issuer exactly.
func WithIssuer(issuer string) Option {
	return func(a *Authenticator) {
		a.issuer = strings.TrimSpace(issuer)
	}
}

// WithAudience requires the "aud" claim to match at least one configured audience.
// Repeated calls accumulate audiences; a token is accepted if it names ANY of them.
func WithAudience(aud ...string) Option {
	return func(a *Authenticator) {
		for _, v := range aud {
			if s := strings.TrimSpace(v); s != "" && !slices.Contains(a.audiences, s) {
				a.audiences = append(a.audiences, s)
			}
		}
	}
}

// WithLeeway sets clock-skew tolerance applied to exp/nbf/iat checks.
func WithLeeway(d time.Duration) Option {
	return func(a *Authenticator) {
		if d >= 0 {
			a.leeway = d
		}
	}
}

// WithRolePrefix sets the scope prefix applied when projecting JWT "roles" claims (default "role:").
func WithRolePrefix(prefix string) Option {
	return func(a *Authenticator) {
		a.rolePrefix = prefix
	}
}

// WithClock overrides the clock used for token expiry and JWKS cache TTL evaluation.
func WithClock(now func() time.Time) Option {
	return func(a *Authenticator) {
		if now != nil {
			a.now = now
		}
	}
}

// jwkKey pairs a decoded public key with its optional JWK "alg" constraint.
type jwkKey struct {
	pub any
	alg string
}

type jwksRefreshCall struct {
	done chan struct{}
	err  error
}

// Authenticator verifies incoming Bearer/header JWT tokens and projects verified claims into *security.Identity.
type Authenticator struct {
	mu sync.RWMutex

	// baseOpts stores programmatic Options (excluding dynamic config keys) so Reload
	// rebuilds verifier state cleanly without stale fields left over from old configs.
	baseOpts []Option

	// Settings (applied by Options at construction and atomically replaced by Reload).
	headerName        string
	staticKeys        map[string]any
	jwksURL           string
	jwksTTL           time.Duration
	refreshCooldown   time.Duration
	failureBackoff    time.Duration
	failureBackoffMax time.Duration
	httpClient        *http.Client
	ownsHTTPClient    bool
	proxy             func(*http.Request) (*url.URL, error)
	maxTokenBytes     int
	allowedAlgs       []string
	issuer            string
	audiences         []string
	leeway            time.Duration
	rolePrefix        string
	now               func() time.Time

	// JWKS cache state.
	jwksGen         uint64 // bumped whenever jwksURL changes so in-flight fetches for the old URL are discarded
	jwksKeys        map[string]jwkKey
	jwksFetchedAt   time.Time        // last successful fetch
	lastRefreshAt   time.Time        // last completed fetch attempt (unknown-kid cooldown anchor)
	refreshFailures int              // consecutive failed fetches
	nextRefreshAt   time.Time        // negative-cache deadline after a failed fetch (zero when healthy)
	refreshInFlight *jwksRefreshCall // coalesced background-detached refresh call
}

var (
	_ security.Authenticator = (*Authenticator)(nil)
	_ plugin.Reloader        = (*Authenticator)(nil)
	_ plugin.Inspector       = (*Authenticator)(nil)
	_ plugin.Stopper         = (*Authenticator)(nil)
	_ plugin.FilterProvider  = (*Authenticator)(nil)
	_ plugin.FilterFactory   = (*Authenticator)(nil)
)

func newDefaultHTTPClient(proxy func(*http.Request) (*url.URL, error)) *http.Client {
	tr := &http.Transport{
		Proxy:                 proxy, // nil by default: never read HTTP_PROXY/HTTPS_PROXY implicitly
		MaxIdleConns:          16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   5 * time.Second,
	}
}

func newBareAuthenticator() *Authenticator {
	return &Authenticator{
		headerName:        defaultHeaderName,
		staticKeys:        make(map[string]any),
		jwksKeys:          make(map[string]jwkKey),
		jwksTTL:           defaultJWKSTTL,
		refreshCooldown:   defaultRefreshCooldown,
		failureBackoff:    defaultFailureBackoff,
		failureBackoffMax: defaultFailureBackoffMax,
		maxTokenBytes:     DefaultMaxTokenBytes,
		allowedAlgs:       slices.Clone(defaultAllowedAlgs),
		rolePrefix:        "role:",
		now:               time.Now,
	}
}

// NewAuthenticator creates an isolated JWT Authenticator instance.
func NewAuthenticator(opts ...Option) (*Authenticator, error) {
	a := newBareAuthenticator()
	a.baseOpts = slices.Clone(opts)
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if a.httpClient == nil {
		a.httpClient = newDefaultHTTPClient(a.proxy)
		a.ownsHTTPClient = true
	}
	if err := a.validateSettings(); err != nil {
		return nil, err
	}
	return a, nil
}

// Stop closes idle JWKS HTTP transport connections for clients owned by this Authenticator.
func (a *Authenticator) Stop(_ context.Context) error {
	a.mu.RLock()
	hc := a.httpClient
	owned := a.ownsHTTPClient
	a.mu.RUnlock()
	if owned && hc != nil {
		hc.CloseIdleConnections()
	}
	return nil
}

// validateSettings enforces the configuration invariants shared by construction and Reload.
func (a *Authenticator) validateSettings() error {
	if len(a.allowedAlgs) == 0 {
		return errors.New(errors.CodeInvalidArgument, "jwt: allowed signing algorithms list cannot be empty").
			WithDomain(errors.DomainFramework)
	}
	if len(a.staticKeys) == 0 && a.jwksURL == "" {
		return errors.New(errors.CodeInvalidArgument, "jwt: at least one static key or jwks_url must be configured").
			WithDomain(errors.DomainFramework)
	}
	hasHMACKey := false
	for _, k := range a.staticKeys {
		switch tv := k.(type) {
		case []byte:
			hasHMACKey = true
		case *rsa.PublicKey:
			if tv == nil || tv.N == nil || tv.N.BitLen() < minRSABits {
				return errors.Newf(errors.CodeInvalidArgument, "jwt: RSA verification key must be at least %d bits", minRSABits).
					WithDomain(errors.DomainFramework)
			}
		case rsa.PublicKey:
			if tv.N == nil || tv.N.BitLen() < minRSABits {
				return errors.Newf(errors.CodeInvalidArgument, "jwt: RSA verification key must be at least %d bits", minRSABits).
					WithDomain(errors.DomainFramework)
			}
		}
	}
	if hasHMACKey && !slices.ContainsFunc(a.allowedAlgs, func(alg string) bool { return strings.HasPrefix(alg, "HS") }) {
		return errors.New(errors.CodeInvalidArgument, "jwt: HMAC secret configured but no HS256/HS384/HS512 algorithm is allowed").
			WithDomain(errors.DomainFramework).
			WithRemediation("Add HS256 (or HS384/HS512) to allowed_algs, or remove hmac_secret / []byte static keys.")
	}
	return nil
}

// applySettingsLocked copies every setting from src into a. Callers must hold a.mu for writing.
func (a *Authenticator) applySettingsLocked(src *Authenticator) {
	a.headerName = src.headerName
	a.staticKeys = src.staticKeys
	a.jwksURL = src.jwksURL
	a.jwksTTL = src.jwksTTL
	a.refreshCooldown = src.refreshCooldown
	a.failureBackoff = src.failureBackoff
	a.failureBackoffMax = src.failureBackoffMax
	a.httpClient = src.httpClient
	a.ownsHTTPClient = src.ownsHTTPClient
	a.proxy = src.proxy
	a.maxTokenBytes = src.maxTokenBytes
	a.allowedAlgs = src.allowedAlgs
	a.issuer = src.issuer
	a.audiences = src.audiences
	a.leeway = src.leeway
	a.rolePrefix = src.rolePrefix
	a.now = src.now
}

// rawConfig mirrors the security.jwt configuration keys.
type rawConfig struct {
	Header                string        `json:"header" yaml:"header"`
	JWKSURL               string        `json:"jwks_url" yaml:"jwks_url"`
	JWKSTTL               durationValue `json:"jwks_ttl" yaml:"jwks_ttl"`
	JWKSRefreshCooldown   durationValue `json:"jwks_refresh_cooldown" yaml:"jwks_refresh_cooldown"`
	JWKSFailureBackoff    durationValue `json:"jwks_failure_backoff" yaml:"jwks_failure_backoff"`
	JWKSFailureBackoffMax durationValue `json:"jwks_failure_backoff_max" yaml:"jwks_failure_backoff_max"`
	Issuer                string        `json:"issuer" yaml:"issuer"`
	Audiences             stringList    `json:"audiences" yaml:"audiences"`
	AllowedAlgs           stringList    `json:"allowed_algs" yaml:"allowed_algs"`
	Leeway                durationValue `json:"leeway" yaml:"leeway"`
	HMACSecret            string        `json:"hmac_secret" yaml:"hmac_secret"`
	MaxTokenBytes         int           `json:"max_token_bytes" yaml:"max_token_bytes"`
}

func decodeConfig(cfg config.Decoder) (rawConfig, error) {
	var raw rawConfig
	if err := cfg.Decode(&raw); err != nil {
		return raw, errors.Wrap(errors.CodeInvalidArgument, "jwt: decode security.jwt config", err).
			WithDomain(errors.DomainFramework)
	}
	return raw, nil
}

// options converts present (non-empty) configuration keys into Options; absent keys yield no Option.
func (r rawConfig) options() ([]Option, error) {
	var opts []Option
	if r.MaxTokenBytes < 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "jwt: max_token_bytes must not be negative").
			WithDomain(errors.DomainFramework)
	}
	if r.MaxTokenBytes > 0 {
		opts = append(opts, WithMaxTokenBytes(r.MaxTokenBytes))
	}
	if r.Header != "" {
		opts = append(opts, WithHeaderName(r.Header))
	}
	if r.JWKSURL != "" {
		opts = append(opts, WithJWKSURL(r.JWKSURL))
	}
	if d, ok, err := r.JWKSTTL.parse("jwks_ttl"); err != nil {
		return nil, err
	} else if ok {
		if d == 0 {
			return nil, errors.New(errors.CodeInvalidArgument, "jwt: jwks_ttl must be positive").
				WithDomain(errors.DomainFramework)
		}
		opts = append(opts, WithJWKSTTL(d))
	}
	if d, ok, err := r.JWKSRefreshCooldown.parse("jwks_refresh_cooldown"); err != nil {
		return nil, err
	} else if ok {
		opts = append(opts, WithJWKSRefreshCooldown(d))
	}
	base, baseOK, err := r.JWKSFailureBackoff.parse("jwks_failure_backoff")
	if err != nil {
		return nil, err
	}
	maxD, maxOK, err := r.JWKSFailureBackoffMax.parse("jwks_failure_backoff_max")
	if err != nil {
		return nil, err
	}
	if baseOK || maxOK {
		if !baseOK {
			base = -1 // keep current
		}
		if !maxOK {
			maxD = -1 // keep current
		}
		opts = append(opts, WithJWKSFailureBackoff(base, maxD))
	}
	if r.Issuer != "" {
		opts = append(opts, WithIssuer(r.Issuer))
	}
	if len(r.Audiences) > 0 {
		opts = append(opts, WithAudience(r.Audiences...))
	}
	if len(r.AllowedAlgs) > 0 {
		opts = append(opts, WithAllowedAlgs(r.AllowedAlgs...))
	}
	if d, ok, err := r.Leeway.parse("leeway"); err != nil {
		return nil, err
	} else if ok {
		opts = append(opts, WithLeeway(d))
	}
	if r.HMACSecret != "" {
		opts = append(opts, WithStaticKey("", []byte(r.HMACSecret)))
	}
	return opts, nil
}

// durationValue accepts a Go duration string ("30s") or integer nanoseconds (time.Duration JSON form).
type durationValue struct {
	set bool
	num bool
	raw string
	d   time.Duration
}

func (v *durationValue) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		v.raw = strings.TrimSpace(s)
		v.set = v.raw != ""
		return nil
	}
	var n int64
	if err := json.Unmarshal(b, &n); err != nil {
		return errors.New(errors.CodeInvalidArgument, `jwt: duration must be a unit string such as "30s" (or 0 to disable)`).
			WithDomain(errors.DomainFramework).
			WithRemediation(`Use a Go duration string such as "30s" or "5m" (or 0 to disable).`)
	}
	if n != 0 {
		return errors.Newf(errors.CodeInvalidArgument, `jwt: bare number duration %d has no unit`, n).
			WithDomain(errors.DomainFramework).
			WithRemediation(`Use a Go duration string such as "30s" or "5m" (or 0 to disable).`)
	}
	v.set, v.num, v.d = true, true, 0
	return nil
}

func (v durationValue) parse(key string) (time.Duration, bool, error) {
	if !v.set {
		return 0, false, nil
	}
	d := v.d
	if !v.num {
		parsed, err := time.ParseDuration(v.raw)
		if err != nil {
			return 0, false, errors.Newf(errors.CodeInvalidArgument, "jwt: invalid duration for %s", key).
				WithDomain(errors.DomainFramework).
				WithRemediation(`Use a Go duration string such as "30s" or "5m".`)
		}
		d = parsed
	}
	if d < 0 {
		return 0, false, errors.Newf(errors.CodeInvalidArgument, "jwt: %s must not be negative", key).
			WithDomain(errors.DomainFramework)
	}
	return d, true, nil
}

// stringList accepts either a JSON/YAML list of strings or a single comma-separated string
// (the natural shape of --set flags).
type stringList []string

func (l *stringList) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		var out []string
		for part := range strings.SplitSeq(s, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
		*l = out
		return nil
	}
	var list []string
	if err := json.Unmarshal(b, &list); err != nil {
		return errors.New(errors.CodeInvalidArgument, "jwt: expected a list of strings or a comma-separated string").
			WithDomain(errors.DomainFramework)
	}
	*l = list
	return nil
}

func allHSAlgs(algs []string) bool {
	if len(algs) == 0 {
		return false
	}
	for _, a := range algs {
		if !strings.HasPrefix(a, "HS") {
			return false
		}
	}
	return true
}

// NewFromConfig builds a JWT Authenticator from scoped configuration keys under security.jwt.
func NewFromConfig(ctx context.Context, cfg config.Decoder, extra ...Option) (*Authenticator, error) {
	var cfgOpts []Option
	if cfg != nil {
		raw, err := decodeConfig(cfg)
		if err != nil {
			return nil, err
		}
		if cfgOpts, err = raw.options(); err != nil {
			return nil, err
		}
	}
	allOpts := make([]Option, 0, len(cfgOpts)+len(extra))
	allOpts = append(allOpts, cfgOpts...)
	allOpts = append(allOpts, extra...)
	a, err := NewAuthenticator(allOpts...)
	if err != nil {
		return nil, err
	}
	// Record only programmatic extra options as baseOpts so Reload rebuilds cleanly from
	// defaults + extra + new cfg (clearing omitted config fields like hmac_secret/issuer/audiences).
	a.baseOpts = slices.Clone(extra)
	if ctx != nil && a.jwksURL != "" && len(a.staticKeys) == 0 {
		_ = a.RefreshJWKS(ctx)
	}
	return a, nil
}

// Reload rebuilds runtime verification settings cleanly from initial programmatic baseOpts
// plus the newly decoded cfg, so cleared fields (hmac_secret, issuer, audiences, jwks_url)
// and HMAC <-> JWKS mode switches take effect without stale state. An invalid configuration
// is rejected atomically without mutating live settings.
func (a *Authenticator) Reload(ctx context.Context, cfg config.Decoder) error {
	if cfg == nil {
		return nil
	}
	raw, err := decodeConfig(cfg)
	if err != nil {
		return err
	}
	cfgOpts, err := raw.options()
	if err != nil {
		return err
	}

	a.mu.Lock()
	oldClient := a.httpClient
	oldOwned := a.ownsHTTPClient
	cand := newBareAuthenticator()
	cand.httpClient = a.httpClient
	cand.ownsHTTPClient = a.ownsHTTPClient
	for _, opt := range a.baseOpts {
		if opt != nil {
			opt(cand)
		}
	}
	if cand.httpClient == nil {
		cand.httpClient = newDefaultHTTPClient(cand.proxy)
		cand.ownsHTTPClient = true
	}

	_, hasJWKS := cfg.Get("jwks_url")
	_, hasHMAC := cfg.Get("hmac_secret")
	_, hasIssuer := cfg.Get("issuer")
	_, hasAud := cfg.Get("audiences")
	_, hasAlgs := cfg.Get("allowed_algs")

	if hasIssuer && strings.TrimSpace(raw.Issuer) == "" {
		cand.issuer = ""
	}
	if hasAud {
		cand.audiences = nil
	}
	if hasHMAC && raw.HMACSecret == "" {
		delete(cand.staticKeys, "")
	}
	if hasJWKS && strings.TrimSpace(raw.JWKSURL) == "" {
		cand.jwksURL = ""
	}
	// Mode switches when constructed directly via NewAuthenticator(baseOpts...):
	if strings.TrimSpace(raw.JWKSURL) != "" && !hasHMAC {
		if _, isBytes := cand.staticKeys[""].([]byte); isBytes {
			delete(cand.staticKeys, "")
			if !hasAlgs && allHSAlgs(cand.allowedAlgs) {
				cand.allowedAlgs = slices.Clone(defaultAllowedAlgs)
			}
		}
	}
	if raw.HMACSecret != "" && !hasJWKS {
		cand.jwksURL = ""
	}

	for _, opt := range cfgOpts {
		if opt != nil {
			opt(cand)
		}
	}
	if err := cand.validateSettings(); err != nil {
		a.mu.Unlock()
		return err
	}
	urlChanged := cand.jwksURL != a.jwksURL
	clientChanged := cand.httpClient != oldClient
	a.applySettingsLocked(cand)
	if urlChanged {
		a.jwksGen++
		a.jwksKeys = make(map[string]jwkKey)
		a.jwksFetchedAt = time.Time{}
		a.lastRefreshAt = time.Time{}
		a.refreshFailures = 0
		a.nextRefreshAt = time.Time{}
		a.refreshInFlight = nil
	}
	hasNewURL := a.jwksURL != ""
	a.mu.Unlock()

	if oldOwned && oldClient != nil && (urlChanged || clientChanged) {
		oldClient.CloseIdleConnections()
	}
	if urlChanged && hasNewURL {
		return a.RefreshJWKS(ctx)
	}
	return nil
}

// Inspect returns non-secret operational metadata for Admin introspection.
func (a *Authenticator) Inspect() any {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return map[string]any{
		"header":                a.headerName,
		"jwks_url":              a.jwksURL,
		"jwks_ttl":              a.jwksTTL.String(),
		"jwks_refresh_cooldown": a.refreshCooldown.String(),
		"jwks_cached_kids":      len(a.jwksKeys),
		"jwks_refresh_failures": a.refreshFailures,
		"static_kids":           len(a.staticKeys),
		"max_token_bytes":       a.maxTokenBytes,
		"allowed_algs":          slices.Clone(a.allowedAlgs),
		"issuer":                a.issuer,
		"audiences":             slices.Clone(a.audiences),
	}
}

// RefreshJWKS immediately fetches and replaces cached JWKS public keys from the configured endpoint.
// On failure, previously cached keys are retained (stale-if-error) and the request-path refresh
// enters exponential failure backoff; explicit RefreshJWKS calls are never suppressed by backoff.
func (a *Authenticator) RefreshJWKS(ctx context.Context) error {
	a.mu.RLock()
	url := a.jwksURL
	client := a.httpClient
	gen := a.jwksGen
	a.mu.RUnlock()
	if url == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	parsed, err := fetchJWKS(ctx, client, url)

	a.mu.Lock()
	defer a.mu.Unlock()
	if gen != a.jwksGen {
		// The endpoint changed while fetching; never install keys from (or penalize) a stale URL.
		return err
	}
	now := a.now()
	if err != nil {
		// A caller-side cancellation says nothing about endpoint health; don't anchor cooldown or back off for it.
		if ctx.Err() == nil {
			a.lastRefreshAt = now
			a.refreshFailures++
			a.nextRefreshAt = now.Add(a.failureDelayLocked())
		}
		return err
	}
	a.lastRefreshAt = now
	a.jwksKeys = parsed
	a.jwksFetchedAt = now
	a.refreshFailures = 0
	a.nextRefreshAt = time.Time{}
	return nil
}

// failureDelayLocked returns base * 2^(failures-1), capped at max. Callers must hold a.mu.
func (a *Authenticator) failureDelayLocked() time.Duration {
	d := a.failureBackoff
	limit := max(a.failureBackoffMax, d)
	for i := 1; i < a.refreshFailures && d > 0 && d < limit; i++ {
		d *= 2
	}
	return min(d, limit)
}

func fetchJWKS(ctx context.Context, client *http.Client, url string) (map[string]jwkKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, "jwt: build JWKS request", err).
			WithDomain(errors.DomainFramework)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "jwt: fetch JWKS endpoint", err).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, errors.Newf(errors.CodeUnavailable, "jwt: JWKS endpoint returned HTTP %d", resp.StatusCode).
			WithDomain(errors.DomainProtocol).
			WithRetryable(resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes+1))
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "jwt: read JWKS response", err).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	if len(body) > maxJWKSBodyBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted, "jwt: JWKS payload exceeds %d bytes", maxJWKSBodyBytes).
			WithDomain(errors.DomainProtocol)
	}
	return parseJWKS(body)
}

// Authenticate extracts, cryptographically verifies, and converts a JWT from meta into a security.Identity.
func (a *Authenticator) Authenticate(ctx context.Context, meta map[string][]string) (*security.Identity, error) {
	a.mu.RLock()
	headerName := a.headerName
	maxTokenBytes := a.maxTokenBytes
	allowedAlgs := slices.Clone(a.allowedAlgs)
	issuer := a.issuer
	audiences := slices.Clone(a.audiences)
	leeway := a.leeway
	rolePrefix := a.rolePrefix
	nowFn := a.now
	a.mu.RUnlock()

	rawToken := stripBearer(lookupHeader(meta, headerName))
	if rawToken == "" {
		return nil, errors.New(errors.CodeUnauthenticated, "missing authentication JWT token").
			WithDomain(errors.DomainFramework).
			WithRemediation("Provide a valid Bearer JWT in the authorization metadata header.")
	}
	if maxTokenBytes > 0 && len(rawToken) > maxTokenBytes {
		return nil, errors.Newf(errors.CodeUnauthenticated, "JWT token exceeds maximum size of %d bytes", maxTokenBytes).
			WithDomain(errors.DomainFramework).
			WithRemediation("Reduce JWT claim payload size or increase max_token_bytes.")
	}

	parserOpts := []jwtlib.ParserOption{
		jwtlib.WithValidMethods(allowedAlgs),
		jwtlib.WithTimeFunc(nowFn),
		jwtlib.WithExpirationRequired(),
		jwtlib.WithIssuedAt(),
	}
	if issuer != "" {
		parserOpts = append(parserOpts, jwtlib.WithIssuer(issuer))
	}
	if len(audiences) > 0 {
		// A single WithAudience call with every configured audience: golang-jwt v5 overwrites the
		// expected set on each call and (without WithAllAudiences) matches if ANY entry is present.
		parserOpts = append(parserOpts, jwtlib.WithAudience(audiences...))
	}
	if leeway > 0 {
		parserOpts = append(parserOpts, jwtlib.WithLeeway(leeway))
	}

	claims := jwtlib.MapClaims{}
	tok, err := jwtlib.ParseWithClaims(rawToken, claims, func(t *jwtlib.Token) (any, error) {
		if t == nil {
			return nil, errors.New(errors.CodeUnauthenticated, "missing JWT token header").
				WithDomain(errors.DomainFramework)
		}
		alg, _ := t.Header["alg"].(string)
		if alg == "" || strings.EqualFold(alg, "none") || !slices.Contains(allowedAlgs, alg) {
			return nil, errors.Newf(errors.CodeUnauthenticated, "disallowed JWT signing algorithm %q", alg).
				WithDomain(errors.DomainFramework)
		}
		kid, _ := t.Header["kid"].(string)
		return a.lookupVerificationKey(ctx, kid, alg)
	}, parserOpts...)
	if err != nil || tok == nil || !tok.Valid {
		// Propagate explicit unavailable JWKS errors as Unavailable rather than masking upstream outages.
		// lookupVerificationKey only emits sanitized Unavailable errors (no endpoint/transport details).
		if ae := errors.From(err); ae != nil && ae.Code == errors.CodeUnavailable {
			return nil, ae
		}
		return nil, errors.New(errors.CodeUnauthenticated, "invalid or expired JWT credential").
			WithDomain(errors.DomainFramework).
			WithRemediation("Obtain a fresh signed JWT matching issuer, audience, and allowed signing keys.")
	}

	return claimsToIdentity(claims, rolePrefix)
}

func errUnknownKid(kid string) *errors.Error {
	return errors.Newf(errors.CodeUnauthenticated, "unknown JWT signing key kid %q", kid).
		WithDomain(errors.DomainFramework)
}

// errKeysUnavailable is the client-facing outage error: it never carries the JWKS URL or
// transport error text.
func errKeysUnavailable(retryAfter time.Duration) *errors.Error {
	e := errors.New(errors.CodeUnavailable, "JWT signing keys are temporarily unavailable").
		WithDomain(errors.DomainFramework).
		WithRetryable(true).
		WithRemediation("Retry later; the identity provider key set could not be fetched.")
	if retryAfter > 0 {
		e = e.WithRetryAfter(retryAfter)
	}
	return e
}

func (a *Authenticator) jwksFreshLocked(now time.Time) bool {
	return !a.jwksFetchedAt.IsZero() && now.Sub(a.jwksFetchedAt) < a.jwksTTL
}

func verifyJWKAlg(jk jwkKey, kid, tokenAlg string) (any, error) {
	if jk.alg != "" && jk.alg != tokenAlg {
		return nil, errors.Newf(errors.CodeUnauthenticated, "JWT alg %q does not match JWK alg %q for kid %q", tokenAlg, jk.alg, kid).
			WithDomain(errors.DomainFramework)
	}
	return jk.pub, nil
}

func (a *Authenticator) lookupVerificationKey(ctx context.Context, kid, tokenAlg string) (any, error) {
	// 1. Static keys checked first, then a fresh JWKS cache hit (read-lock fast path).
	a.mu.RLock()
	if key, ok := findKey(a.staticKeys, kid); ok {
		a.mu.RUnlock()
		return key, nil
	}
	if a.jwksURL == "" {
		a.mu.RUnlock()
		return nil, errUnknownKid(kid)
	}
	if a.jwksFreshLocked(a.now()) {
		if jk, ok := findKey(a.jwksKeys, kid); ok {
			a.mu.RUnlock()
			return verifyJWKAlg(jk, kid, tokenAlg)
		}
	}
	a.mu.RUnlock()

	// 2. Cache stale/empty or unknown kid: coalesce a single refresh detached from the
	// first caller's cancel while allowing each waiter to abort on its own ctx.Done().
	a.mu.Lock()
	now := a.now()
	fresh := a.jwksFreshLocked(now)
	cached, found := findKey(a.jwksKeys, kid)
	backoffLeft := time.Duration(0)
	if !a.nextRefreshAt.IsZero() && now.Before(a.nextRefreshAt) {
		backoffLeft = a.nextRefreshAt.Sub(now)
	}
	recentlyRefreshed := !a.lastRefreshAt.IsZero() && now.Sub(a.lastRefreshAt) < a.refreshCooldown

	if fresh && found {
		a.mu.Unlock()
		return verifyJWKAlg(cached, kid, tokenAlg)
	}
	if fresh && (recentlyRefreshed || backoffLeft > 0) {
		// Within TTL the cached set is authoritative; don't let unknown kids hammer the endpoint.
		a.mu.Unlock()
		return nil, errUnknownKid(kid)
	}
	if backoffLeft > 0 {
		a.mu.Unlock()
		// Stale cache during failure backoff: serve the last good key if we have it.
		if found {
			return verifyJWKAlg(cached, kid, tokenAlg)
		}
		return nil, errKeysUnavailable(backoffLeft)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		a.mu.Unlock()
		return nil, errors.From(err)
	}

	call := a.refreshInFlight
	if call == nil {
		call = &jwksRefreshCall{done: make(chan struct{})}
		a.refreshInFlight = call
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		go func(c *jwksRefreshCall, fCtx context.Context, cancelFn context.CancelFunc) {
			defer cancelFn()
			defer close(c.done)
			c.err = a.RefreshJWKS(fCtx)
			a.mu.Lock()
			if a.refreshInFlight == c {
				a.refreshInFlight = nil
			}
			a.mu.Unlock()
		}(call, fetchCtx, cancel)
	}
	a.mu.Unlock()

	select {
	case <-call.done:
	case <-ctx.Done():
		return nil, errors.From(ctx.Err())
	}

	if call.err != nil {
		if found {
			return verifyJWKAlg(cached, kid, tokenAlg) // stale-if-error
		}
		if fresh {
			return nil, errUnknownKid(kid)
		}
		a.mu.RLock()
		retryAfter := time.Duration(0)
		if !a.nextRefreshAt.IsZero() {
			retryAfter = a.nextRefreshAt.Sub(a.now())
		}
		a.mu.RUnlock()
		return nil, errKeysUnavailable(retryAfter)
	}

	a.mu.RLock()
	defer a.mu.RUnlock()
	if jk, ok := findKey(a.jwksKeys, kid); ok {
		return verifyJWKAlg(jk, kid, tokenAlg)
	}
	return nil, errUnknownKid(kid)
}

func findKey[V any](keys map[string]V, kid string) (V, bool) {
	var zero V
	if len(keys) == 0 {
		return zero, false
	}
	if key, ok := keys[kid]; ok {
		return key, true
	}
	if kid == "" && len(keys) == 1 {
		for _, only := range keys {
			return only, true
		}
	}
	return zero, false
}

// Filters implements plugin.FilterProvider so JWT auth can attach declaratively via app.App.
func (a *Authenticator) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "jwt",
			Plugin:      "security/jwt",
			Priority:    pipeline.PriorityAuthN,
			Stages:      []pipeline.Stage{pipeline.StageServer, pipeline.StagePeerInbound},
			Interceptor: ServerInterceptor(a),
		},
	}
}

// NewFilter implements plugin.FilterFactory.
func (a *Authenticator) NewFilter(_ context.Context, _ config.Decoder) (pipeline.Interceptor, error) {
	return ServerInterceptor(a), nil
}

func hasUntrustedDelegationHeader(meta map[string][]string, id *security.Identity) bool {
	if len(meta) == 0 {
		return false
	}
	found := false
	for k := range meta {
		if strings.EqualFold(k, DelegationHeader) {
			found = true
			break
		}
	}
	if !found {
		return false
	}
	if id == nil || id.DelegatedBy == "" {
		return true
	}
	return strings.TrimSpace(lookupHeader(meta, DelegationHeader)) != id.DelegatedBy
}

func stripHeaderClone(meta message.Metadata, name string) message.Metadata {
	cp := meta.Clone()
	for k := range cp {
		if strings.EqualFold(k, name) {
			delete(cp, k)
		}
	}
	return cp
}

type sanitizedStream struct {
	pipeline.Stream
	meta message.Metadata
}

func (s *sanitizedStream) Meta() message.Metadata { return s.meta }
func (s *sanitizedStream) Unwrap() pipeline.Stream { return s.Stream }
func (s *sanitizedStream) Close() error {
	if cl, ok := s.Stream.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

// ServerInterceptor enforces JWT authentication on Unary and Stream calls, strips untrusted
// inbound x-delegated-by metadata headers, and injects security.Identity into Context.
func ServerInterceptor(auth security.Authenticator) pipeline.Interceptor {
	return pipeline.FuncInterceptor{
		Unary: func(next pipeline.Handler) pipeline.Handler {
			return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
				var meta map[string][]string
				if req != nil {
					meta = req.Meta
				}
				id, err := auth.Authenticate(ctx, meta)
				if err != nil {
					return nil, err
				}
				if req != nil && hasUntrustedDelegationHeader(req.Meta, id) {
					req = req.Clone()
					req.Meta = stripHeaderClone(req.Meta, DelegationHeader)
				}
				return next(security.WithIdentity(ctx, id), req)
			}
		},
		Stream: func(next pipeline.StreamHandler) pipeline.StreamHandler {
			return func(ctx context.Context, s pipeline.Stream) error {
				var meta map[string][]string
				if s != nil {
					meta = s.Meta()
				}
				id, err := auth.Authenticate(ctx, meta)
				if err != nil {
					return err
				}
				idCtx := security.WithIdentity(ctx, id)
				if s != nil {
					if hasUntrustedDelegationHeader(meta, id) {
						s = &sanitizedStream{Stream: s, meta: stripHeaderClone(s.Meta(), DelegationHeader)}
					}
					s = pipeline.WithStreamContext(s, idCtx)
				}
				return next(idCtx, s)
			}
		},
	}
}

func claimsToIdentity(claims jwtlib.MapClaims, rolePrefix string) (*security.Identity, error) {
	sub, err := claims.GetSubject()
	if err != nil || strings.TrimSpace(sub) == "" {
		return nil, errors.New(errors.CodeUnauthenticated, "JWT credential missing required sub claim").
			WithDomain(errors.DomainFramework)
	}

	delegatedBy := extractDelegatedBy(claims)
	pType := extractPrincipalType(claims, delegatedBy)
	scopes := extractScopesAndRoles(claims, rolePrefix)

	rawClaims := make(map[string]any, len(claims))
	for k, v := range claims {
		rawClaims[k] = v
	}

	return &security.Identity{
		Subject:     sub,
		Type:        pType,
		Scopes:      scopes,
		Claims:      rawClaims,
		DelegatedBy: delegatedBy,
	}, nil
}

func extractPrincipalType(claims jwtlib.MapClaims, delegatedBy string) security.PrincipalType {
	// An RFC 8693 actor/delegation always means an agent acting on someone's behalf; a token
	// must not be able to dodge agent-specific authorization (approval hooks) via its type claim.
	if delegatedBy != "" {
		return security.PrincipalAgent
	}
	for _, key := range []string{"principal_type", "type"} {
		if raw, ok := claims[key].(string); ok {
			switch security.PrincipalType(strings.ToLower(strings.TrimSpace(raw))) {
			case security.PrincipalHuman, security.PrincipalService, security.PrincipalAgent, security.PrincipalAnonymous:
				return security.PrincipalType(strings.ToLower(strings.TrimSpace(raw)))
			}
		}
	}
	return security.PrincipalService
}

func extractDelegatedBy(claims jwtlib.MapClaims) string {
	if act, ok := claims["act"].(map[string]any); ok {
		if actorSub, ok := act["sub"].(string); ok && strings.TrimSpace(actorSub) != "" {
			return strings.TrimSpace(actorSub)
		}
	}
	if d, ok := claims["delegated_by"].(string); ok && strings.TrimSpace(d) != "" {
		return strings.TrimSpace(d)
	}
	return ""
}

func extractScopesAndRoles(claims jwtlib.MapClaims, rolePrefix string) []string {
	var out []string
	seen := make(map[string]struct{})
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}

	for _, claimKey := range []string{"scope", "scp", "scopes"} {
		switch v := claims[claimKey].(type) {
		case string:
			for _, part := range strings.Fields(v) {
				add(part)
			}
		case []string:
			for _, part := range v {
				add(part)
			}
		case []any:
			for _, item := range v {
				if s, ok := item.(string); ok {
					add(s)
				}
			}
		}
	}

	switch roles := claims["roles"].(type) {
	case string:
		for _, r := range strings.Fields(roles) {
			if rolePrefix != "" && !strings.HasPrefix(r, rolePrefix) {
				add(rolePrefix + r)
			} else {
				add(r)
			}
		}
	case []string:
		for _, r := range roles {
			if rolePrefix != "" && !strings.HasPrefix(r, rolePrefix) {
				add(rolePrefix + r)
			} else {
				add(r)
			}
		}
	case []any:
		for _, item := range roles {
			if r, ok := item.(string); ok {
				r = strings.TrimSpace(r)
				if r != "" {
					if rolePrefix != "" && !strings.HasPrefix(r, rolePrefix) {
						add(rolePrefix + r)
					} else {
						add(r)
					}
				}
			}
		}
	}

	return out
}

func lookupHeader(meta map[string][]string, name string) string {
	if len(meta) == 0 {
		return ""
	}
	if vals := meta[name]; len(vals) > 0 && vals[0] != "" {
		return vals[0]
	}
	for k, vals := range meta {
		if strings.EqualFold(k, name) && len(vals) > 0 && vals[0] != "" {
			return vals[0]
		}
	}
	return ""
}

func stripBearer(raw string) string {
	raw = strings.TrimSpace(raw)
	if len(raw) >= 7 && strings.EqualFold(raw[:7], "bearer ") {
		return strings.TrimSpace(raw[7:])
	}
	return raw
}

// --- RFC 7517 JWKS decoder (zero external deps beyond Go stdlib) ---

type jwkEntry struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func parseJWKS(data []byte) (map[string]jwkKey, error) {
	// Decode entries individually so one key with unexpected field types is skipped like any other
	// malformed key instead of invalidating the whole document.
	var doc struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "jwt: decode JWKS JSON", err).
			WithDomain(errors.DomainProtocol)
	}
	out := make(map[string]jwkKey, len(doc.Keys))
	for _, rawEntry := range doc.Keys {
		var entry jwkEntry
		if err := json.Unmarshal(rawEntry, &entry); err != nil {
			continue
		}
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		// Unsupported kty/crv (e.g. "oct", X25519, future types), weak RSA keys (< 2048 bits), or
		// malformed key material only disqualifies that entry; remaining keys stay usable.
		pub, err := decodeJWK(entry)
		if err != nil || pub == nil {
			continue
		}
		out[entry.Kid] = jwkKey{pub: pub, alg: strings.TrimSpace(entry.Alg)}
	}
	if len(doc.Keys) > 0 && len(out) == 0 {
		return nil, errors.Newf(errors.CodeUnavailable, "jwt: JWKS contains %d keys but none is a usable signing key", len(doc.Keys)).
			WithDomain(errors.DomainProtocol)
	}
	return out, nil
}

func decodeJWK(entry jwkEntry) (any, error) {
	switch entry.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(entry.N)
		if err != nil || len(nBytes) == 0 {
			return nil, fmt.Errorf("invalid RSA modulus n")
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(entry.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 8 {
			return nil, fmt.Errorf("invalid RSA exponent e")
		}
		var eInt uint64
		for _, b := range eBytes {
			eInt = (eInt << 8) | uint64(b)
		}
		if eInt < 2 || eInt > uint64(^uint(0)>>1) {
			return nil, fmt.Errorf("invalid RSA exponent value")
		}
		n := new(big.Int).SetBytes(nBytes)
		if n.BitLen() < minRSABits {
			return nil, fmt.Errorf("RSA modulus too small (%d bits < %d)", n.BitLen(), minRSABits)
		}
		return &rsa.PublicKey{
			N: n,
			E: int(eInt),
		}, nil

	case "EC":
		var (
			curve     elliptic.Curve
			ecdhCurve ecdh.Curve
			coordSize int
		)
		switch entry.Crv {
		case "P-256":
			curve = elliptic.P256()
			ecdhCurve = ecdh.P256()
			coordSize = 32
		case "P-384":
			curve = elliptic.P384()
			ecdhCurve = ecdh.P384()
			coordSize = 48
		case "P-521":
			curve = elliptic.P521()
			ecdhCurve = ecdh.P521()
			coordSize = 66
		default:
			return nil, fmt.Errorf("unsupported EC curve %q", entry.Crv)
		}
		xRaw, err := base64.RawURLEncoding.DecodeString(entry.X)
		if err != nil || len(xRaw) == 0 || len(xRaw) > coordSize {
			return nil, fmt.Errorf("invalid EC x coordinate")
		}
		yRaw, err := base64.RawURLEncoding.DecodeString(entry.Y)
		if err != nil || len(yRaw) == 0 || len(yRaw) > coordSize {
			return nil, fmt.Errorf("invalid EC y coordinate")
		}
		uncompressed := make([]byte, 1+2*coordSize)
		uncompressed[0] = 0x04
		copy(uncompressed[1+(coordSize-len(xRaw)):1+coordSize], xRaw)
		copy(uncompressed[1+coordSize+(coordSize-len(yRaw)):], yRaw)
		if _, err := ecdhCurve.NewPublicKey(uncompressed); err != nil {
			return nil, fmt.Errorf("EC point not on curve %s: %w", entry.Crv, err)
		}
		return &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(xRaw),
			Y:     new(big.Int).SetBytes(yRaw),
		}, nil

	case "OKP":
		if entry.Crv != "Ed25519" {
			return nil, fmt.Errorf("unsupported OKP curve %q", entry.Crv)
		}
		xRaw, err := base64.RawURLEncoding.DecodeString(entry.X)
		if err != nil || len(xRaw) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("invalid Ed25519 public key length")
		}
		return ed25519.PublicKey(xRaw), nil

	default:
		return nil, fmt.Errorf("unsupported JWK key type %q", entry.Kty)
	}
}
