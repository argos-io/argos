// Package apikey implements constant-time API Key / Bearer token authentication,
// hot key rotation via plugin.Reloader, and Unary/Stream Identity injection.
package apikey

import (
	"context"
	"crypto/subtle"
	"slices"
	"strings"
	"sync"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
)

// KeyEntry associates a secret API token with its authenticated Identity.
type KeyEntry struct {
	Key      string
	Identity security.Identity
}

// Option configures an apikey Authenticator.
type Option func(*Authenticator)

// WithHeaderName customizes the header key inspected for API keys (default: authorization / x-api-key).
func WithHeaderName(name string) Option {
	return func(a *Authenticator) {
		if h := strings.ToLower(strings.TrimSpace(name)); h != "" {
			a.headerName = h
		}
	}
}

// WithEntries populates initial KeyEntry credentials.
func WithEntries(entries ...KeyEntry) Option {
	return func(a *Authenticator) {
		a.UpdateKeys(entries)
	}
}

// DelegationHeader is the client-supplied metadata key that may carry the
// human principal an Agent acts on behalf of. It is ignored unless explicitly
// trusted via WithTrustedDelegationHeader / config key "trust_delegation_header".
const DelegationHeader = "x-delegated-by"

// WithTrustedDelegationHeader opts in to copying the client-supplied
// x-delegated-by header into Identity.DelegatedBy for authenticated Agent
// principals. The header is unauthenticated input (any key holder can set any
// value), so enable it only when the key holder is trusted to assert
// delegation (e.g. a first-party gateway that already verified the human).
func WithTrustedDelegationHeader(trust bool) Option {
	return func(a *Authenticator) {
		a.trustDelegation = trust
	}
}

// Authenticator validates API keys with constant-time comparison and supports hot key rotation.
type Authenticator struct {
	mu              sync.RWMutex
	headerName      string
	entries         []KeyEntry
	trustDelegation bool
}

var (
	_ security.Authenticator = (*Authenticator)(nil)
	_ plugin.Reloader        = (*Authenticator)(nil)
)

// NewAuthenticator creates an API key Authenticator.
func NewAuthenticator(opts ...Option) *Authenticator {
	a := &Authenticator{headerName: "authorization"}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a
}

// UpdateKeys atomically replaces configured API key entries.
func (a *Authenticator) UpdateKeys(entries []KeyEntry) {
	cp := make([]KeyEntry, len(entries))
	for i, e := range entries {
		e.Identity = cloneIdentity(e.Identity)
		cp[i] = e
	}
	a.mu.Lock()
	a.entries = cp
	a.mu.Unlock()
}

// Reload updates keys from config keys list if provided via config.Decoder.
func (a *Authenticator) Reload(_ context.Context, cfg config.Decoder) error {
	if cfg == nil {
		return nil
	}
	if h := strings.ToLower(strings.TrimSpace(cfg.String("header", ""))); h != "" {
		a.mu.Lock()
		a.headerName = h
		a.mu.Unlock()
	}
	if _, ok := cfg.Get("trust_delegation_header"); ok {
		trust := cfg.Bool("trust_delegation_header", false)
		a.mu.Lock()
		a.trustDelegation = trust
		a.mu.Unlock()
	}
	return nil
}

func (a *Authenticator) Authenticate(_ context.Context, meta map[string][]string) (*security.Identity, error) {
	a.mu.RLock()
	headerName := a.headerName
	entries := a.entries
	trustDelegation := a.trustDelegation
	a.mu.RUnlock()

	raw := lookupHeader(meta, headerName)
	if raw == "" && headerName == "authorization" {
		raw = lookupHeader(meta, "x-api-key")
	}
	token := stripBearer(raw)
	if token == "" {
		return nil, errors.New(errors.CodeUnauthenticated, "missing API key credential").
			WithDomain(errors.DomainFramework).
			WithRemediation("Provide a valid Bearer token or x-api-key header.")
	}

	var matched *KeyEntry
	tokenBytes := []byte(token)
	for i := range entries {
		if subtle.ConstantTimeCompare(tokenBytes, []byte(entries[i].Key)) == 1 {
			e := entries[i]
			matched = &e
		}
	}
	if matched == nil {
		return nil, errors.New(errors.CodeUnauthenticated, "invalid API key credential").
			WithDomain(errors.DomainFramework).
			WithRemediation("Verify the API key credential or rotate expired tokens.")
	}

	id := cloneIdentity(matched.Identity)
	// x-delegated-by is caller-controlled: by default the configured identity
	// is authoritative and the header is ignored (prevents spoofed audit
	// trails). Only trusted Agent keys may assert a delegating principal.
	if trustDelegation && id.Type == security.PrincipalAgent {
		if del := strings.TrimSpace(lookupHeader(meta, DelegationHeader)); del != "" {
			id.DelegatedBy = del
		}
	}
	return &id, nil
}

// ServerInterceptor enforces auth on Unary and Stream calls and injects security.Identity into Context.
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

func cloneIdentity(in security.Identity) security.Identity {
	cp := in
	cp.Scopes = slices.Clone(in.Scopes)
	if in.Claims != nil {
		cp.Claims = make(map[string]any, len(in.Claims))
		for k, v := range in.Claims {
			cp.Claims[k] = v
		}
	}
	return cp
}
