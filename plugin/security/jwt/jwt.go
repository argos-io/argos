// Package jwt implements JWT/JWS verification with static keys and RFC 7517 JWKS
// endpoint key rotation, RFC 8693 actor delegation mapping, and server Filter/Interceptor injection.
package jwt

import (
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
	defaultHeaderName     = "authorization"
	defaultJWKSTTL        = 5 * time.Minute
	defaultRefreshBackoff = 100 * time.Millisecond
	maxJWKSBodyBytes      = 4 << 20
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

// WithJWKSRefreshCooldown sets the minimum delay between forced refreshes on unknown kid misses.
func WithJWKSRefreshCooldown(d time.Duration) Option {
	return func(a *Authenticator) {
		if d >= 0 {
			a.refreshCooldown = d
		}
	}
}

// WithHTTPClient overrides the HTTP client used to fetch JWKS documents.
func WithHTTPClient(c *http.Client) Option {
	return func(a *Authenticator) {
		if c != nil {
			a.httpClient = c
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
func WithAudience(aud ...string) Option {
	return func(a *Authenticator) {
		for _, v := range aud {
			if s := strings.TrimSpace(v); s != "" {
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

// Authenticator verifies incoming Bearer/header JWT tokens and projects verified claims into *security.Identity.
type Authenticator struct {
	mu              sync.RWMutex
	refreshMu       sync.Mutex
	headerName      string
	staticKeys      map[string]any
	jwksURL         string
	jwksTTL         time.Duration
	refreshCooldown time.Duration
	jwksKeys        map[string]any
	jwksFetchedAt   time.Time
	lastForceAt     time.Time
	httpClient      *http.Client
	allowedAlgs     []string
	issuer          string
	audiences       []string
	leeway          time.Duration
	rolePrefix      string
	now             func() time.Time
}

var (
	_ security.Authenticator = (*Authenticator)(nil)
	_ plugin.Reloader        = (*Authenticator)(nil)
	_ plugin.Inspector       = (*Authenticator)(nil)
	_ plugin.FilterProvider  = (*Authenticator)(nil)
	_ plugin.FilterFactory   = (*Authenticator)(nil)
)

// NewAuthenticator creates an isolated JWT Authenticator instance.
func NewAuthenticator(opts ...Option) (*Authenticator, error) {
	a := &Authenticator{
		headerName:      defaultHeaderName,
		staticKeys:      make(map[string]any),
		jwksKeys:        make(map[string]any),
		jwksTTL:         defaultJWKSTTL,
		refreshCooldown: defaultRefreshBackoff,
		httpClient:      &http.Client{Timeout: 5 * time.Second},
		allowedAlgs:     slices.Clone(defaultAllowedAlgs),
		rolePrefix:      "role:",
		now:             time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if len(a.allowedAlgs) == 0 {
		return nil, errors.New(errors.CodeInvalidArgument, "jwt: allowed signing algorithms list cannot be empty").
			WithDomain(errors.DomainFramework)
	}
	if len(a.staticKeys) == 0 && a.jwksURL == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "jwt: at least one static key or jwks_url must be configured").
			WithDomain(errors.DomainFramework)
	}
	return a, nil
}

// NewFromConfig builds a JWT Authenticator from scoped configuration keys under security.jwt.
func NewFromConfig(ctx context.Context, cfg config.Decoder, extra ...Option) (*Authenticator, error) {
	var opts []Option
	if cfg != nil {
		var raw struct {
			Header      string   `json:"header" yaml:"header"`
			JWKSURL     string   `json:"jwks_url" yaml:"jwks_url"`
			JWKSTTL     string   `json:"jwks_ttl" yaml:"jwks_ttl"`
			Issuer      string   `json:"issuer" yaml:"issuer"`
			Audiences   []string `json:"audiences" yaml:"audiences"`
			AllowedAlgs []string `json:"allowed_algs" yaml:"allowed_algs"`
			Leeway      string   `json:"leeway" yaml:"leeway"`
			HMACSecret  string   `json:"hmac_secret" yaml:"hmac_secret"`
		}
		_ = cfg.Decode(&raw)
		if raw.Header != "" {
			opts = append(opts, WithHeaderName(raw.Header))
		}
		if raw.JWKSURL != "" {
			opts = append(opts, WithJWKSURL(raw.JWKSURL))
		}
		if d, err := time.ParseDuration(raw.JWKSTTL); err == nil && d > 0 {
			opts = append(opts, WithJWKSTTL(d))
		}
		if raw.Issuer != "" {
			opts = append(opts, WithIssuer(raw.Issuer))
		}
		if len(raw.Audiences) > 0 {
			opts = append(opts, WithAudience(raw.Audiences...))
		}
		if len(raw.AllowedAlgs) > 0 {
			opts = append(opts, WithAllowedAlgs(raw.AllowedAlgs...))
		}
		if d, err := time.ParseDuration(raw.Leeway); err == nil && d >= 0 {
			opts = append(opts, WithLeeway(d))
		}
		if raw.HMACSecret != "" {
			opts = append(opts, WithStaticKey("", []byte(raw.HMACSecret)))
		}
	}
	opts = append(opts, extra...)
	a, err := NewAuthenticator(opts...)
	if err != nil {
		return nil, err
	}
	if ctx != nil && a.jwksURL != "" && len(a.staticKeys) == 0 {
		_ = a.RefreshJWKS(ctx)
	}
	return a, nil
}

// Reload updates runtime-reloadable verification settings without dropping existing caches unnecessarily.
func (a *Authenticator) Reload(ctx context.Context, cfg config.Decoder) error {
	if cfg == nil {
		return nil
	}
	var raw struct {
		Header  string `json:"header" yaml:"header"`
		JWKSURL string `json:"jwks_url" yaml:"jwks_url"`
		Issuer  string `json:"issuer" yaml:"issuer"`
	}
	if err := cfg.Decode(&raw); err != nil {
		return errors.Wrap(errors.CodeInvalidArgument, "jwt: decode reload config", err).
			WithDomain(errors.DomainFramework)
	}
	a.mu.Lock()
	if h := strings.ToLower(strings.TrimSpace(raw.Header)); h != "" {
		a.headerName = h
	}
	if raw.Issuer != "" {
		a.issuer = strings.TrimSpace(raw.Issuer)
	}
	urlChanged := raw.JWKSURL != "" && raw.JWKSURL != a.jwksURL
	if raw.JWKSURL != "" {
		a.jwksURL = strings.TrimSpace(raw.JWKSURL)
	}
	a.mu.Unlock()
	if urlChanged {
		return a.RefreshJWKS(ctx)
	}
	return nil
}

// Inspect returns non-secret operational metadata for Admin introspection.
func (a *Authenticator) Inspect() any {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return map[string]any{
		"header":           a.headerName,
		"jwks_url":         a.jwksURL,
		"jwks_ttl":         a.jwksTTL.String(),
		"jwks_cached_kids": len(a.jwksKeys),
		"static_kids":      len(a.staticKeys),
		"allowed_algs":     slices.Clone(a.allowedAlgs),
		"issuer":           a.issuer,
		"audiences":        slices.Clone(a.audiences),
	}
}

// RefreshJWKS immediately fetches and replaces cached JWKS public keys from the configured endpoint.
func (a *Authenticator) RefreshJWKS(ctx context.Context) error {
	a.mu.RLock()
	url := a.jwksURL
	client := a.httpClient
	a.mu.RUnlock()
	if url == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return errors.Wrap(errors.CodeInternal, "jwt: build JWKS request", err).
			WithDomain(errors.DomainFramework)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "jwt: fetch JWKS endpoint", err).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errors.Newf(errors.CodeUnavailable, "jwt: JWKS endpoint returned HTTP %d", resp.StatusCode).
			WithDomain(errors.DomainProtocol).
			WithRetryable(resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes+1))
	if err != nil {
		return errors.Wrap(errors.CodeUnavailable, "jwt: read JWKS response", err).
			WithDomain(errors.DomainProtocol).
			WithRetryable(true)
	}
	if len(body) > maxJWKSBodyBytes {
		return errors.Newf(errors.CodeResourceExhausted, "jwt: JWKS payload exceeds %d bytes", maxJWKSBodyBytes).
			WithDomain(errors.DomainProtocol)
	}

	parsed, err := parseJWKS(body)
	if err != nil {
		return err
	}

	a.mu.Lock()
	a.jwksKeys = parsed
	a.jwksFetchedAt = a.now()
	a.mu.Unlock()
	return nil
}

// Authenticate extracts, cryptographically verifies, and converts a JWT from meta into a security.Identity.
func (a *Authenticator) Authenticate(ctx context.Context, meta map[string][]string) (*security.Identity, error) {
	a.mu.RLock()
	headerName := a.headerName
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

	parserOpts := []jwtlib.ParserOption{
		jwtlib.WithValidMethods(allowedAlgs),
		jwtlib.WithTimeFunc(nowFn),
		jwtlib.WithExpirationRequired(),
	}
	if issuer != "" {
		parserOpts = append(parserOpts, jwtlib.WithIssuer(issuer))
	}
	for _, aud := range audiences {
		parserOpts = append(parserOpts, jwtlib.WithAudience(aud))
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
		return a.lookupVerificationKey(ctx, kid)
	}, parserOpts...)
	if err != nil || tok == nil || !tok.Valid {
		// Propagate explicit unavailable JWKS errors as Unavailable rather than masking upstream outages.
		if ae := errors.From(err); ae != nil && ae.Code == errors.CodeUnavailable {
			return nil, ae
		}
		return nil, errors.New(errors.CodeUnauthenticated, "invalid or expired JWT credential").
			WithDomain(errors.DomainFramework).
			WithRemediation("Obtain a fresh signed JWT matching issuer, audience, and allowed signing keys.")
	}

	return claimsToIdentity(claims, rolePrefix)
}

func (a *Authenticator) lookupVerificationKey(ctx context.Context, kid string) (any, error) {
	// 1. Static keys checked first.
	a.mu.RLock()
	if key, ok := a.staticKeys[kid]; ok {
		a.mu.RUnlock()
		return key, nil
	}
	if kid == "" && len(a.staticKeys) == 1 {
		for _, only := range a.staticKeys {
			a.mu.RUnlock()
			return only, nil
		}
	}
	jwksURL := a.jwksURL
	ttl := a.jwksTTL
	cooldown := a.refreshCooldown
	fetchedAt := a.jwksFetchedAt
	now := a.now()
	if !fetchedAt.IsZero() && now.Sub(fetchedAt) < ttl {
		if key, ok := findKey(a.jwksKeys, kid); ok {
			a.mu.RUnlock()
			return key, nil
		}
	}
	a.mu.RUnlock()

	if jwksURL == "" {
		return nil, errors.Newf(errors.CodeUnauthenticated, "unknown JWT signing key kid %q", kid).
			WithDomain(errors.DomainFramework)
	}

	// 2. Cache stale or unknown kid: coalesce single refresh guarded by cooldown.
	a.refreshMu.Lock()
	defer a.refreshMu.Unlock()

	a.mu.RLock()
	now = a.now()
	fresh := !a.jwksFetchedAt.IsZero() && now.Sub(a.jwksFetchedAt) < a.jwksTTL
	if fresh {
		if key, ok := findKey(a.jwksKeys, kid); ok {
			a.mu.RUnlock()
			return key, nil
		}
	}
	recentlyForced := !a.lastForceAt.IsZero() && now.Sub(a.lastForceAt) < cooldown
	a.mu.RUnlock()

	if fresh && recentlyForced {
		return nil, errors.Newf(errors.CodeUnauthenticated, "unknown JWT signing key kid %q", kid).
			WithDomain(errors.DomainFramework)
	}

	a.mu.Lock()
	a.lastForceAt = a.now()
	a.mu.Unlock()

	if err := a.RefreshJWKS(ctx); err != nil {
		return nil, err
	}

	a.mu.RLock()
	defer a.mu.RUnlock()
	if key, ok := findKey(a.jwksKeys, kid); ok {
		return key, nil
	}
	return nil, errors.Newf(errors.CodeUnauthenticated, "unknown JWT signing key kid %q", kid).
		WithDomain(errors.DomainFramework)
}

func findKey(keys map[string]any, kid string) (any, bool) {
	if len(keys) == 0 {
		return nil, false
	}
	if key, ok := keys[kid]; ok {
		return key, true
	}
	if kid == "" && len(keys) == 1 {
		for _, only := range keys {
			return only, true
		}
	}
	return nil, false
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

// ServerInterceptor enforces JWT authentication on Unary and Stream calls and injects security.Identity into Context.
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
	for _, key := range []string{"principal_type", "type"} {
		if raw, ok := claims[key].(string); ok {
			switch security.PrincipalType(strings.ToLower(strings.TrimSpace(raw))) {
			case security.PrincipalHuman, security.PrincipalService, security.PrincipalAgent, security.PrincipalAnonymous:
				return security.PrincipalType(strings.ToLower(strings.TrimSpace(raw)))
			}
		}
	}
	if delegatedBy != "" {
		return security.PrincipalAgent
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

type jwkDocument struct {
	Keys []jwkEntry `json:"keys"`
}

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

func parseJWKS(data []byte) (map[string]any, error) {
	var doc jwkDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "jwt: decode JWKS JSON", err).
			WithDomain(errors.DomainProtocol)
	}
	out := make(map[string]any, len(doc.Keys))
	for _, entry := range doc.Keys {
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		pub, err := decodeJWK(entry)
		if err != nil {
			// Skip unsupported key types/curves in mixed JWKS sets cleanly rather than failing whole set
			// unless none parse? Wait: return error only on malformed keys of supported types.
			return nil, errors.Wrap(errors.CodeUnavailable, fmt.Sprintf("jwt: invalid JWK kid %q", entry.Kid), err).
				WithDomain(errors.DomainProtocol)
		}
		if pub != nil {
			out[entry.Kid] = pub
		}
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
		return &rsa.PublicKey{
			N: new(big.Int).SetBytes(nBytes),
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
