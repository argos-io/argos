// Package apikey implements constant-time API Key / Bearer token authentication,
// hot key rotation via plugin.Reloader, and Unary/Stream Identity injection.
package apikey

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/plugin"
	"github.com/argos-io/argos/core/security"
)

var apikeyConfigSchema = json.RawMessage(`{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"type": "object",
	"additionalProperties": false,
	"properties": {
		"header": {
			"type": "string",
			"default": "authorization",
			"x-mutability": "dynamic",
			"description": "Metadata header inspected for API keys (falls back to x-api-key when header is authorization)."
		},
		"trusted_delegation_header": {
			"type": "boolean",
			"default": false,
			"x-mutability": "dynamic",
			"description": "Opt-in trust for inbound x-delegated-by metadata on authenticated PrincipalAgent credentials."
		},
		"trust_delegation_header": {
			"type": "boolean",
			"default": false,
			"x-mutability": "dynamic",
			"description": "Alias for trusted_delegation_header."
		},
		"keys": {
			"type": "array",
			"x-sensitive": true,
			"x-mutability": "dynamic",
			"description": "Allowed API keys (secret strings or key entry objects).",
			"items": {
				"type": "string",
				"x-sensitive": true
			}
		},
		"entries": {
			"type": "array",
			"x-mutability": "dynamic",
			"description": "Structured API key entries mapping secret keys to principal identities.",
			"items": {
				"type": "object",
				"properties": {
					"key": {"type": "string", "x-sensitive": true},
					"key_sha256": {"type": "string", "x-sensitive": true, "description": "Pre-computed hex-encoded SHA-256 digest of the API key (optional sha256: prefix). Mutually exclusive with key."},
					"subject": {"type": "string"},
					"type": {"type": "string"},
					"scopes": {"type": "array", "items": {"type": "string"}},
					"delegated_by": {"type": "string"},
					"identity": {
						"type": "object",
						"properties": {
							"subject": {"type": "string"},
							"type": {"type": "string"},
							"scopes": {"type": "array", "items": {"type": "string"}},
							"delegated_by": {"type": "string"}
						}
					}
				}
			}
		}
	}
}`)

// Descriptor returns the immutable plugin Descriptor for API key authentication.
func Descriptor() *plugin.Descriptor {
	return &plugin.Descriptor{
		Ref:          plugin.Ref{Kind: plugin.KindSecurity, Name: "apikey"},
		Version:      "0.1.0",
		Description:  "Constant-time SHA-256 API key authenticator supporting hot key rotation and delegation header sanitization",
		ConfigPrefix: "security.apikey",
		ConfigSchema: apikeyConfigSchema,
		New: func(ctx context.Context, cfg config.Decoder, _ plugin.Resolver) (plugin.Instance, error) {
			return NewFromConfig(ctx, cfg)
		},
	}
}

// HashKey returns the lowercase hex-encoded SHA-256 digest of key suitable for KeyEntry.KeySHA256.
func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// KeyEntry associates a secret API token (or its pre-computed SHA-256 digest)
// with its authenticated Identity. Key and KeySHA256 are mutually exclusive.
type KeyEntry struct {
	Key       string            `json:"key,omitempty" yaml:"key,omitempty"`
	KeySHA256 string            `json:"key_sha256,omitempty" yaml:"key_sha256,omitempty"`
	Identity  security.Identity `json:"identity" yaml:"identity"`
}

type compiledEntry struct {
	entry  KeyEntry
	digest [sha256.Size]byte
	valid  bool
}

type authState struct {
	headerName      string
	entries         []compiledEntry
	trustDelegation bool
}

// Option configures an apikey Authenticator.
type Option func(*authState)

// WithHeaderName customizes the header key inspected for API keys (default: authorization / x-api-key).
func WithHeaderName(name string) Option {
	return func(st *authState) {
		if h := strings.ToLower(strings.TrimSpace(name)); h != "" {
			st.headerName = h
		}
	}
}

// WithEntries populates initial KeyEntry credentials.
func WithEntries(entries ...KeyEntry) Option {
	return func(st *authState) {
		st.entries = compileEntries(entries)
	}
}

// DelegationHeader is the client-supplied metadata key that may carry the
// human principal an Agent acts on behalf of. It is ignored unless explicitly
// trusted via WithTrustedDelegationHeader / config key "trusted_delegation_header".
const DelegationHeader = "x-delegated-by"

// WithTrustedDelegationHeader opts in to copying the client-supplied
// x-delegated-by header into Identity.DelegatedBy for authenticated Agent
// principals. The header is unauthenticated input (any key holder can set any
// value), so enable it only when the key holder is trusted to assert
// delegation (e.g. a first-party gateway that already verified the human).
func WithTrustedDelegationHeader(trust bool) Option {
	return func(st *authState) {
		st.trustDelegation = trust
	}
}

// Authenticator validates API keys using fixed-length SHA-256 constant-time
// digest comparisons and supports lock-free hot key rotation via atomic.Pointer.
type Authenticator struct {
	writeMu  sync.Mutex
	baseOpts []Option
	state    atomic.Pointer[authState]
}

var (
	_ security.Authenticator = (*Authenticator)(nil)
	_ plugin.Reloader        = (*Authenticator)(nil)
	_ plugin.Inspector       = (*Authenticator)(nil)
	_ plugin.FilterProvider  = (*Authenticator)(nil)
	_ plugin.FilterFactory   = (*Authenticator)(nil)
)

// NewAuthenticator creates an API key Authenticator.
func NewAuthenticator(opts ...Option) *Authenticator {
	st := &authState{headerName: "authorization"}
	for _, opt := range opts {
		if opt != nil {
			opt(st)
		}
	}
	a := &Authenticator{baseOpts: slices.Clone(opts)}
	a.state.Store(st)
	return a
}

// NewFromConfig builds an API key Authenticator from scoped configuration keys under security.apikey.
func NewFromConfig(ctx context.Context, cfg config.Decoder, opts ...Option) (*Authenticator, error) {
	a := NewAuthenticator(opts...)
	if cfg != nil {
		if err := a.Reload(ctx, cfg); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func parseSHA256Hex(raw string) ([sha256.Size]byte, bool) {
	var out [sha256.Size]byte
	s := strings.TrimSpace(raw)
	if len(s) >= 7 && strings.EqualFold(s[:7], "sha256:") {
		s = strings.TrimSpace(s[7:])
	}
	if len(s) != sha256.Size*2 {
		return out, false
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != sha256.Size {
		return out, false
	}
	copy(out[:], b)
	return out, true
}

func compileEntries(entries []KeyEntry) []compiledEntry {
	cp := make([]compiledEntry, len(entries))
	for i, e := range entries {
		e.Identity = cloneIdentity(e.Identity)
		hasKey := e.Key != ""
		hasHash := strings.TrimSpace(e.KeySHA256) != ""
		var (
			digest [sha256.Size]byte
			valid  bool
		)
		switch {
		case hasKey && !hasHash:
			digest = sha256.Sum256([]byte(e.Key))
			valid = true
		case !hasKey && hasHash:
			digest, valid = parseSHA256Hex(e.KeySHA256)
		}
		cp[i] = compiledEntry{
			entry:  e,
			digest: digest,
			valid:  valid,
		}
	}
	return cp
}

func cloneAuthState(st *authState) *authState {
	if st == nil {
		return &authState{headerName: "authorization"}
	}
	cpEntries := make([]compiledEntry, len(st.entries))
	for i, ce := range st.entries {
		ce.entry.Identity = cloneIdentity(ce.entry.Identity)
		cpEntries[i] = ce
	}
	return &authState{
		headerName:      st.headerName,
		entries:         cpEntries,
		trustDelegation: st.trustDelegation,
	}
}

func (a *Authenticator) currentState() *authState {
	if a == nil {
		return &authState{headerName: "authorization"}
	}
	if st := a.state.Load(); st != nil {
		return st
	}
	return &authState{headerName: "authorization"}
}

// UpdateKeys atomically replaces configured API key entries with precomputed SHA-256 digests.
func (a *Authenticator) UpdateKeys(entries []KeyEntry) {
	compiled := compileEntries(entries)
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	cur := a.currentState()
	next := &authState{
		headerName:      cur.headerName,
		entries:         compiled,
		trustDelegation: cur.trustDelegation,
	}
	a.state.Store(next)
}

type rawKeyItem struct {
	Key         string                 `json:"key"`
	KeySHA256   string                 `json:"key_sha256"`
	Identity    *security.Identity     `json:"identity"`
	Subject     string                 `json:"subject"`
	Type        security.PrincipalType `json:"type"`
	Scopes      []string               `json:"scopes"`
	Claims      map[string]any         `json:"claims"`
	DelegatedBy string                 `json:"delegated_by"`
}

func (r *rawKeyItem) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	var plain string
	if err := json.Unmarshal(b, &plain); err == nil {
		r.Key = plain
		r.Subject = "apikey"
		r.Type = security.PrincipalService
		return nil
	}
	type alias rawKeyItem
	var obj alias
	if err := json.Unmarshal(b, &obj); err != nil {
		return err
	}
	*r = rawKeyItem(obj)
	return nil
}

type rawKeyList []rawKeyItem

func (l *rawKeyList) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	var csv string
	if err := json.Unmarshal(b, &csv); err == nil {
		parts := strings.Split(csv, ",")
		items := make([]rawKeyItem, 0, len(parts))
		for _, p := range parts {
			items = append(items, rawKeyItem{
				Key:     strings.TrimSpace(p),
				Subject: "apikey",
				Type:    security.PrincipalService,
			})
		}
		*l = items
		return nil
	}
	var items []rawKeyItem
	if err := json.Unmarshal(b, &items); err != nil {
		return err
	}
	*l = items
	return nil
}

// Reload atomically updates header, delegation trust, and rotated key entries from config.Decoder.
func (a *Authenticator) Reload(_ context.Context, cfg config.Decoder) error {
	if cfg == nil {
		return nil
	}
	_, hasKeys := cfg.Get("keys")
	_, hasEntries := cfg.Get("entries")

	var rotated []compiledEntry
	if hasKeys || hasEntries {
		var raw struct {
			Keys    rawKeyList   `json:"keys"`
			Entries []rawKeyItem `json:"entries"`
		}
		if err := cfg.Decode(&raw); err != nil {
			return errors.Wrap(errors.CodeInvalidArgument, "apikey: invalid key configuration", err).
				WithDomain(errors.DomainFramework)
		}
		var items []rawKeyItem
		if hasKeys {
			items = append(items, raw.Keys...)
		}
		if hasEntries {
			items = append(items, raw.Entries...)
		}
		parsed := make([]KeyEntry, len(items))
		for i, item := range items {
			hasKey := strings.TrimSpace(item.Key) != ""
			hasHash := strings.TrimSpace(item.KeySHA256) != ""
			switch {
			case !hasKey && !hasHash:
				return errors.New(errors.CodeInvalidArgument, "apikey: key entry must specify key or key_sha256").
					WithDomain(errors.DomainFramework)
			case hasKey && hasHash:
				return errors.New(errors.CodeInvalidArgument, "apikey: key entry must not specify both key and key_sha256").
					WithDomain(errors.DomainFramework)
			case hasHash:
				if _, ok := parseSHA256Hex(item.KeySHA256); !ok {
					return errors.New(errors.CodeInvalidArgument, "apikey: key_sha256 must be a valid 64-character hex SHA-256 digest").
						WithDomain(errors.DomainFramework)
				}
			}
			var id security.Identity
			if item.Identity != nil {
				id = cloneIdentity(*item.Identity)
			}
			if item.Subject != "" {
				id.Subject = item.Subject
			}
			if item.Type != "" {
				id.Type = item.Type
			}
			if len(item.Scopes) > 0 {
				id.Scopes = slices.Clone(item.Scopes)
			}
			if len(item.Claims) > 0 {
				id.Claims = make(map[string]any, len(item.Claims))
				for k, v := range item.Claims {
					id.Claims[k] = v
				}
			}
			if item.DelegatedBy != "" {
				id.DelegatedBy = item.DelegatedBy
			}
			if id.Subject == "" {
				id.Subject = "apikey"
			}
			if id.Type == "" {
				id.Type = security.PrincipalService
			}
			parsed[i] = KeyEntry{Key: item.Key, KeySHA256: item.KeySHA256, Identity: id}
		}
		rotated = compileEntries(parsed)
	}

	var (
		hasTrustOpt bool
		trustVal    bool
	)
	for _, key := range []string{"trust_delegation_header", "trusted_delegation_header"} {
		if b, ok, err := decodeStrictBool(cfg, key); err != nil {
			return err
		} else if ok {
			hasTrustOpt = true
			trustVal = b
		}
	}

	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	next := &authState{headerName: "authorization"}
	for _, opt := range a.baseOpts {
		if opt != nil {
			opt(next)
		}
	}
	if h := strings.ToLower(strings.TrimSpace(cfg.String("header", ""))); h != "" {
		next.headerName = h
	}
	if hasTrustOpt {
		next.trustDelegation = trustVal
	}
	if hasKeys || hasEntries {
		next.entries = rotated
	}
	a.state.Store(next)
	return nil
}

func decodeStrictBool(cfg config.Decoder, key string) (bool, bool, error) {
	raw, present := cfg.Get(key)
	if !present || raw == nil {
		return false, false, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, true, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, nil
		case "false":
			return false, true, nil
		}
	}
	return false, false, errors.Newf(errors.CodeInvalidArgument, "apikey: %s must be a boolean", key).
		WithDomain(errors.DomainFramework)
}

// Inspect returns non-secret operational metadata for Admin introspection.
func (a *Authenticator) Inspect() any {
	st := a.currentState()
	valid := 0
	for i := range st.entries {
		if st.entries[i].valid {
			valid++
		}
	}
	return map[string]any{
		"header":                    st.headerName,
		"configured_keys":           valid,
		"trusted_delegation_header": st.trustDelegation,
	}
}

// Filters implements plugin.FilterProvider on StageServer at PriorityAuthN.
func (a *Authenticator) Filters() []pipeline.FilterSpec {
	return []pipeline.FilterSpec{
		{
			Name:        "apikey",
			Plugin:      "security/apikey",
			Priority:    pipeline.PriorityAuthN,
			Stages:      []pipeline.Stage{pipeline.StageServer},
			Interceptor: ServerInterceptor(a),
		},
	}
}

// NewFilter implements plugin.FilterFactory, overlaying per-rule configuration onto a child Authenticator when supplied.
func (a *Authenticator) NewFilter(ctx context.Context, cfg config.Decoder) (pipeline.Interceptor, error) {
	rf := &apikeyRuleFilter{parent: a}
	if cfg != nil && len(cfg.Keys()) > 0 {
		if err := rf.Reload(ctx, cfg); err != nil {
			return nil, err
		}
	}
	return rf, nil
}

type apikeyRuleFilter struct {
	parent   *Authenticator
	override atomic.Pointer[Authenticator]
}

var (
	_ pipeline.Interceptor = (*apikeyRuleFilter)(nil)
	_ plugin.Reloader      = (*apikeyRuleFilter)(nil)
	_ plugin.Inspector     = (*apikeyRuleFilter)(nil)
)

func (f *apikeyRuleFilter) active() *Authenticator {
	if ov := f.override.Load(); ov != nil {
		return ov
	}
	return f.parent
}

func (f *apikeyRuleFilter) WrapUnary(next pipeline.Handler) pipeline.Handler {
	return func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
		return ServerInterceptor(f.active()).WrapUnary(next)(ctx, req)
	}
}

func (f *apikeyRuleFilter) WrapStream(next pipeline.StreamHandler) pipeline.StreamHandler {
	return func(ctx context.Context, s pipeline.Stream) error {
		return ServerInterceptor(f.active()).WrapStream(next)(ctx, s)
	}
}

func (f *apikeyRuleFilter) Reload(ctx context.Context, cfg config.Decoder) error {
	if cfg == nil || len(cfg.Keys()) == 0 {
		f.override.Store(nil)
		return nil
	}
	parentSnap := cloneAuthState(f.parent.currentState())
	child := NewAuthenticator(func(st *authState) {
		*st = *cloneAuthState(parentSnap)
	})
	if err := child.Reload(ctx, cfg); err != nil {
		return err
	}
	f.override.Store(child)
	return nil
}

func (f *apikeyRuleFilter) Inspect() any {
	return f.active().Inspect()
}

func (a *Authenticator) Authenticate(_ context.Context, meta map[string][]string) (*security.Identity, error) {
	st := a.currentState()

	raw := lookupHeader(meta, st.headerName)
	if raw == "" && st.headerName == "authorization" {
		raw = lookupHeader(meta, "x-api-key")
	}
	token := stripBearer(raw)
	if token == "" {
		return nil, errors.New(errors.CodeUnauthenticated, "missing API key credential").
			WithDomain(errors.DomainFramework).
			WithRemediation("Provide a valid Bearer token or x-api-key header.")
	}

	tokenDigest := sha256.Sum256([]byte(token))
	var matched *KeyEntry
	for i := range st.entries {
		ce := &st.entries[i]
		if ce.valid && subtle.ConstantTimeCompare(tokenDigest[:], ce.digest[:]) == 1 {
			e := ce.entry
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
	if st.trustDelegation && id.Type == security.PrincipalAgent {
		if del := strings.TrimSpace(lookupHeader(meta, DelegationHeader)); del != "" {
			id.DelegatedBy = del
		}
	}
	return &id, nil
}

// isAuthorizedDelegationHeader reports whether an inbound x-delegated-by header
// in meta was legitimately accepted into id.DelegatedBy.
func isAuthorizedDelegationHeader(auth security.Authenticator, meta map[string][]string, id *security.Identity) bool {
	if id == nil || id.Type != security.PrincipalAgent || id.DelegatedBy == "" {
		return false
	}
	if ak, ok := auth.(*Authenticator); ok {
		if !ak.currentState().trustDelegation {
			return false
		}
	}
	return strings.TrimSpace(lookupHeader(meta, DelegationHeader)) == id.DelegatedBy
}

func hasHeader(meta map[string][]string, name string) bool {
	for k := range meta {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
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

// ServerInterceptor enforces auth on Unary and Stream calls, strips untrusted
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
				if req != nil && hasHeader(req.Meta, DelegationHeader) && !isAuthorizedDelegationHeader(auth, req.Meta, id) {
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
					if hasHeader(meta, DelegationHeader) && !isAuthorizedDelegationHeader(auth, meta, id) {
						s = &sanitizedStream{Stream: s, meta: stripHeaderClone(s.Meta(), DelegationHeader)}
					}
					s = pipeline.WithStreamContext(s, idCtx)
				}
				return next(idCtx, s)
			}
		},
	}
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
