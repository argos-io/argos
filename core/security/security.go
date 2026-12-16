// Package security defines caller Identity (carried strictly in context.Context),
// authentication/authorization interfaces, and PII redaction hooks.
package security

import "context"

// PrincipalType classifies the authenticated caller entity.
type PrincipalType string

const (
	PrincipalAnonymous PrincipalType = "anonymous"
	PrincipalHuman     PrincipalType = "human"
	PrincipalService   PrincipalType = "service"
	PrincipalAgent     PrincipalType = "agent"
)

// Identity represents the authenticated principal and optional delegation chain.
type Identity struct {
	Subject     string         `json:"subject"`
	Type        PrincipalType  `json:"type"`
	Scopes      []string       `json:"scopes,omitempty"`
	Claims      map[string]any `json:"claims,omitempty"`
	DelegatedBy string         `json:"delegated_by,omitempty"`
}

type identityContextKey struct{}

// WithIdentity returns a child context carrying id.
func WithIdentity(ctx context.Context, id *Identity) context.Context {
	return context.WithValue(ctx, identityContextKey{}, id)
}

// IdentityFromContext retrieves the Identity stored in ctx, if any.
func IdentityFromContext(ctx context.Context) (*Identity, bool) {
	if ctx == nil {
		return nil, false
	}
	id, ok := ctx.Value(identityContextKey{}).(*Identity)
	return id, ok && id != nil
}

// Action describes the operation being authorized.
type Action struct {
	Service    string
	Method     string
	SideEffect string
	Idempotent bool
}

// Authenticator extracts and verifies caller Identity from incoming metadata.
type Authenticator interface {
	Authenticate(ctx context.Context, meta map[string][]string) (*Identity, error)
}

// Authorizer enforces access control policies for an Identity performing an Action.
type Authorizer interface {
	Authorize(ctx context.Context, id *Identity, action Action) error
}

// Redactor masks sensitive fields before data enters logs, traces, or recordings.
type Redactor interface {
	Redact(sensitiveFields []string, v any) any
	RedactMeta(sensitiveKeys []string, meta map[string][]string) map[string][]string
}
