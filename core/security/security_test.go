package security_test

import (
	"testing"

	"github.com/argos-io/argos/core/security"
)

func TestIdentityContextPropagation(t *testing.T) {
	t.Parallel()

	if id, ok := security.IdentityFromContext(nil); ok || id != nil {
		t.Fatalf("expected no identity from nil context")
	}
	if id, ok := security.IdentityFromContext(security.WithIdentity(t.Context(), nil)); ok || id != nil {
		t.Fatalf("expected nil identity pointer to report ok=false")
	}

	want := &security.Identity{
		Subject: "spiffe://acme/svc/orders",
		Type:    security.PrincipalService,
		Scopes:  []string{"orders:write"},
	}
	ctx := security.WithIdentity(t.Context(), want)
	got, ok := security.IdentityFromContext(ctx)
	if !ok || got.Subject != want.Subject || got.Type != security.PrincipalService {
		t.Fatalf("unexpected identity: %+v (%v)", got, ok)
	}
}
