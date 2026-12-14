package jwt_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	jwtlib "github.com/golang-jwt/jwt/v5"

	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/pipeline"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/jwt"
	"github.com/argos-io/argos/plugin/std/security/rbac"
)

func padBytes(b []byte, size int) []byte {
	if len(b) >= size {
		return b
	}
	out := make([]byte, size)
	copy(out[size-len(b):], b)
	return out
}

func rsaToJWK(kid string, pub *rsa.PublicKey) map[string]any {
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	return map[string]any{
		"kty": "RSA",
		"kid": kid,
		"use": "sig",
		"alg": "RS256",
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(eBytes),
	}
}

func ecToJWK(kid string, pub *ecdsa.PublicKey) map[string]any {
	return map[string]any{
		"kty": "EC",
		"kid": kid,
		"use": "sig",
		"alg": "ES256",
		"crv": "P-256",
		"x":   base64.RawURLEncoding.EncodeToString(padBytes(pub.X.Bytes(), 32)),
		"y":   base64.RawURLEncoding.EncodeToString(padBytes(pub.Y.Bytes(), 32)),
	}
}

func edToJWK(kid string, pub ed25519.PublicKey) map[string]any {
	return map[string]any{
		"kty": "OKP",
		"kid": kid,
		"use": "sig",
		"alg": "EdDSA",
		"crv": "Ed25519",
		"x":   base64.RawURLEncoding.EncodeToString(pub),
	}
}

func TestJWTStaticKeysRS256ES256EdDSAAndRejectionCases(t *testing.T) {
	t.Parallel()

	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongRSA, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Unix(1_760_000_000, 0)
	auth, err := jwt.NewAuthenticator(
		jwt.WithStaticKeys(map[string]any{
			"rsa-1": &rsaPriv.PublicKey,
			"ec-1":  &ecPriv.PublicKey,
			"ed-1":  edPub,
		}),
		jwt.WithIssuer("https://auth.argos.internal"),
		jwt.WithAudience("argos-api"),
		jwt.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	sign := func(method jwtlib.SigningMethod, kid string, key any, claims jwtlib.MapClaims) string {
		tok := jwtlib.NewWithClaims(method, claims)
		if kid != "" {
			tok.Header["kid"] = kid
		}
		s, err := tok.SignedString(key)
		if err != nil {
			t.Fatalf("SignedString: %v", err)
		}
		return s
	}

	baseClaims := func(sub string) jwtlib.MapClaims {
		return jwtlib.MapClaims{
			"sub": sub,
			"iss": "https://auth.argos.internal",
			"aud": []string{"argos-api"},
			"exp": now.Add(10 * time.Minute).Unix(),
			"iat": now.Unix(),
		}
	}

	// 1. RS256 valid token with scope string + roles list
	cRSA := baseClaims("alice")
	cRSA["principal_type"] = "human"
	cRSA["scope"] = "orders:read orders:write"
	cRSA["roles"] = []string{"auditor"}
	id, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodRS256, "rsa-1", rsaPriv, cRSA)},
	})
	if err != nil {
		t.Fatalf("RS256 auth failed: %v", err)
	}
	if id.Subject != "alice" || id.Type != security.PrincipalHuman {
		t.Fatalf("unexpected identity: %+v", id)
	}
	wantScopes := map[string]bool{"orders:read": false, "orders:write": false, "role:auditor": false}
	for _, s := range id.Scopes {
		wantScopes[s] = true
	}
	for k, ok := range wantScopes {
		if !ok {
			t.Fatalf("missing scope %q in %v", k, id.Scopes)
		}
	}

	// 2. ES256 valid token with scp slice
	cEC := baseClaims("svc-billing")
	cEC["scp"] = []string{"billing:charge"}
	id, err = auth.Authenticate(t.Context(), map[string][]string{
		"Authorization": {"bearer " + sign(jwtlib.SigningMethodES256, "ec-1", ecPriv, cEC)},
	})
	if err != nil {
		t.Fatalf("ES256 auth failed: %v", err)
	}
	if id.Subject != "svc-billing" || id.Type != security.PrincipalService {
		t.Fatalf("unexpected ES256 identity: %+v", id)
	}

	// 3. EdDSA valid token
	cED := baseClaims("agent-01")
	cED["principal_type"] = "agent"
	cED["scopes"] = []string{"search:read"}
	id, err = auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodEdDSA, "ed-1", edPriv, cED)},
	})
	if err != nil {
		t.Fatalf("EdDSA auth failed: %v", err)
	}
	if id.Subject != "agent-01" || id.Type != security.PrincipalAgent {
		t.Fatalf("unexpected EdDSA identity: %+v", id)
	}

	// 4. Reject expired token
	cExp := baseClaims("alice")
	cExp["exp"] = now.Add(-1 * time.Minute).Unix()
	if _, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodRS256, "rsa-1", rsaPriv, cExp)},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated for expired token, got %v", err)
	}

	// 5. Reject wrong signature
	if _, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodRS256, "rsa-1", wrongRSA, baseClaims("alice"))},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated for bad signature, got %v", err)
	}

	// 6. Reject alg=none attack
	unsignedTok := jwtlib.NewWithClaims(jwtlib.SigningMethodNone, baseClaims("alice"))
	unsignedTok.Header["kid"] = "rsa-1"
	noneStr, err := unsignedTok.SignedString(jwtlib.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + noneStr},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated for alg=none, got %v", err)
	}

	// 7. Reject wrong issuer
	cBadIss := baseClaims("alice")
	cBadIss["iss"] = "https://evil.example"
	if _, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodRS256, "rsa-1", rsaPriv, cBadIss)},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated for bad issuer, got %v", err)
	}

	// 8. Reject missing sub
	cNoSub := baseClaims("")
	delete(cNoSub, "sub")
	if _, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + sign(jwtlib.SigningMethodRS256, "rsa-1", rsaPriv, cNoSub)},
	}); errors.CodeOf(err) != errors.CodeUnauthenticated {
		t.Fatalf("expected CodeUnauthenticated for missing sub, got %v", err)
	}
}

func TestJWKSFetchCacheAndKeyRotation(t *testing.T) {
	t.Parallel()

	rsaPriv1, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecPriv2, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, edPriv3 := func() (ed25519.PublicKey, ed25519.PrivateKey) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return pub, priv
	}()

	var rotated atomic.Bool
	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		keys := []map[string]any{
			rsaToJWK("k1", &rsaPriv1.PublicKey),
		}
		if rotated.Load() {
			keys = append(keys,
				ecToJWK("k2", &ecPriv2.PublicKey),
				edToJWK("k3", edPriv3.Public().(ed25519.PublicKey)),
			)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	}))
	defer srv.Close()

	now := time.Unix(1_760_000_000, 0)
	auth, err := jwt.NewAuthenticator(
		jwt.WithJWKSURL(srv.URL),
		jwt.WithJWKSTTL(10*time.Minute),
		jwt.WithJWKSRefreshCooldown(0),
		jwt.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	makeTok := func(method jwtlib.SigningMethod, kid string, key any, sub string) string {
		tok := jwtlib.NewWithClaims(method, jwtlib.MapClaims{
			"sub": sub,
			"exp": now.Add(time.Hour).Unix(),
		})
		tok.Header["kid"] = kid
		s, err := tok.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	// Repeated authentications with k1 hit cache (only 1 JWKS fetch).
	for i := range 3 {
		id, err := auth.Authenticate(t.Context(), map[string][]string{
			"authorization": {"Bearer " + makeTok(jwtlib.SigningMethodRS256, "k1", rsaPriv1, "u1")},
		})
		if err != nil || id.Subject != "u1" {
			t.Fatalf("call %d failed: id=%+v err=%v", i, id, err)
		}
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("expected 1 cached JWKS fetch, got %d", got)
	}

	// Rotate server JWKS to expose k2 (EC P-256) and k3 (Ed25519); unknown kid triggers rotation refresh!
	rotated.Store(true)
	id2, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + makeTok(jwtlib.SigningMethodES256, "k2", ecPriv2, "u2")},
	})
	if err != nil || id2.Subject != "u2" {
		t.Fatalf("rotated EC k2 auth failed: id=%+v err=%v", id2, err)
	}
	id3, err := auth.Authenticate(t.Context(), map[string][]string{
		"authorization": {"Bearer " + makeTok(jwtlib.SigningMethodEdDSA, "k3", edPriv3, "u3")},
	})
	if err != nil || id3.Subject != "u3" {
		t.Fatalf("rotated EdDSA k3 auth failed: id=%+v err=%v", id3, err)
	}
	if got := fetches.Load(); got != 2 {
		t.Fatalf("expected 2 total JWKS fetches (initial + rotation refresh), got %d", got)
	}
}

func TestJWTDelegatedAgentIdentityWithRBACApprovalHook(t *testing.T) {
	t.Parallel()

	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_760_000_000, 0)
	auth, err := jwt.NewAuthenticator(
		jwt.WithStaticKey("agent-key", edPub),
		jwt.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatal(err)
	}

	var approvedFor atomic.Value
	authz := rbac.NewAuthorizer(
		rbac.WithRules(rbac.Rule{
			Name:           "agent-order-ops",
			Principals:     []security.PrincipalType{security.PrincipalAgent},
			Services:       []string{"orders.v1.OrderService"},
			Methods:        []string{"*"},
			RequiredScopes: []string{"orders:cancel", "role:autonomous-agent"},
		}),
		rbac.WithAgentApprovalHook(func(ctx context.Context, id *security.Identity, act security.Action) error {
			approvedFor.Store(id.Subject + "<-" + id.DelegatedBy)
			if act.SideEffect == string(contract.SideEffectDestructive) && id.DelegatedBy == "" {
				return errors.New(errors.CodePermissionDenied, "missing human delegator")
			}
			return nil
		}),
	)

	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodEdDSA, jwtlib.MapClaims{
		"sub":            "agent-planner",
		"principal_type": "agent",
		"scope":          "orders:cancel",
		"roles":          []string{"autonomous-agent"},
		"act": map[string]any{
			"sub": "human-alice",
		},
		"exp": now.Add(time.Hour).Unix(),
	})
	tok.Header["kid"] = "agent-key"
	signed, err := tok.SignedString(edPriv)
	if err != nil {
		t.Fatal(err)
	}

	handler := jwt.ServerInterceptor(auth).WrapUnary(
		rbac.ServerInterceptor(authz).WrapUnary(func(ctx context.Context, req *message.Envelope) (*message.Envelope, error) {
			id, ok := security.IdentityFromContext(ctx)
			if !ok {
				return nil, errors.New(errors.CodeInternal, "missing identity in context")
			}
			if id.DelegatedBy != "human-alice" {
				t.Fatalf("expected DelegatedBy=human-alice, got %q", id.DelegatedBy)
			}
			return &message.Envelope{Service: req.Service, Method: req.Method}, nil
		}),
	)

	ci := pipeline.CallInfo{
		Service: "orders.v1.OrderService",
		Method:  "CancelOrder",
		Operation: &contract.Operation{
			Name:       "CancelOrder",
			SideEffect: contract.SideEffectDestructive,
		},
	}
	ctx := pipeline.WithCallInfo(t.Context(), ci)
	resp, err := handler(ctx, &message.Envelope{
		Service: "orders.v1.OrderService",
		Method:  "CancelOrder",
		Meta: map[string][]string{
			"authorization": {"Bearer " + signed},
		},
	})
	if err != nil {
		t.Fatalf("delegated agent request failed: %v", err)
	}
	if resp.Method != "CancelOrder" {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if got, _ := approvedFor.Load().(string); got != "agent-planner<-human-alice" {
		t.Fatalf("unexpected approval hook invocation: %q", got)
	}
}
