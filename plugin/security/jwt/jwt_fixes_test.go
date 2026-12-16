package jwt_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	jwtlib "github.com/golang-jwt/jwt/v5"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/security"
	"github.com/argos-io/argos/plugin/security/jwt"
)

// jwksStub is an in-process http.RoundTripper serving per-host JWKS documents without sockets,
// so it is fully deterministic inside testing/synctest bubbles.
type jwksStub struct {
	mu      sync.Mutex
	status  map[string]int
	body    map[string][]byte
	fetches map[string]int
	total   atomic.Int32
}

func newJWKSStub() *jwksStub {
	return &jwksStub{status: map[string]int{}, body: map[string][]byte{}, fetches: map[string]int{}}
}

func (s *jwksStub) RoundTrip(r *http.Request) (*http.Response, error) {
	s.total.Add(1)
	s.mu.Lock()
	host := r.URL.Host
	s.fetches[host]++
	status, body := s.status[host], s.body[host]
	s.mu.Unlock()
	if status == 0 {
		status = http.StatusOK
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    r,
	}, nil
}

func (s *jwksStub) setKeys(t *testing.T, host string, keys ...any) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	s.setRaw(host, http.StatusOK, raw)
}

func (s *jwksStub) setRaw(host string, status int, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status[host] = status
	s.body[host] = body
}

func (s *jwksStub) fail(host string) { s.setRaw(host, http.StatusServiceUnavailable, nil) }

func (s *jwksStub) count(host string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fetches[host]
}

type edKey struct {
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey
}

func newEdKey(t *testing.T) edKey {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return edKey{pub: pub, priv: priv}
}

// signEd signs claims with EdDSA; exp defaults to time.Now()+1h (fake time inside synctest).
func signEd(t *testing.T, k edKey, kid string, claims jwtlib.MapClaims) string {
	t.Helper()
	if _, ok := claims["exp"]; !ok {
		claims["exp"] = time.Now().Add(time.Hour).Unix()
	}
	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodEdDSA, claims)
	if kid != "" {
		tok.Header["kid"] = kid
	}
	s, err := tok.SignedString(k.priv)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func bearer(tok string) map[string][]string {
	return map[string][]string{"authorization": {"Bearer " + tok}}
}

func TestJWTAudienceMatchesAnyConfiguredAudience(t *testing.T) {
	t.Parallel()
	k := newEdKey(t)

	viaOptions, err := jwt.NewAuthenticator(
		jwt.WithStaticKey("k", k.pub),
		jwt.WithAudience("api-a"),
		jwt.WithAudience("api-b"),
	)
	if err != nil {
		t.Fatal(err)
	}
	viaConfig, err := jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
		"audiences": []string{"api-a", "api-b"},
	}), jwt.WithStaticKey("k", k.pub))
	if err != nil {
		t.Fatal(err)
	}
	viaEnvString, err := jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
		"audiences": "api-a, api-b",
	}), jwt.WithStaticKey("k", k.pub))
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		aud  any
		ok   bool
	}{
		{"first", "api-a", true},
		{"second", "api-b", true},
		{"list-with-second", []string{"other", "api-b"}, true},
		{"neither", "api-c", false},
		{"neither-list", []string{"x", "y"}, false},
		{"missing", nil, false},
	}
	for name, auth := range map[string]*jwt.Authenticator{"options": viaOptions, "config": viaConfig, "env-string": viaEnvString} {
		for _, tc := range cases {
			claims := jwtlib.MapClaims{"sub": "u"}
			if tc.aud != nil {
				claims["aud"] = tc.aud
			}
			_, err := auth.Authenticate(t.Context(), bearer(signEd(t, k, "k", claims)))
			if tc.ok && err != nil {
				t.Fatalf("%s/%s: expected success, got %v", name, tc.name, err)
			}
			if !tc.ok && errors.CodeOf(err) != errors.CodeUnauthenticated {
				t.Fatalf("%s/%s: expected Unauthenticated, got %v", name, tc.name, err)
			}
		}
	}
}

func TestJWKSMixedKeySetSkipsUnusableKeys(t *testing.T) {
	t.Parallel()
	good := newEdKey(t)
	stub := newJWKSStub()
	stub.setKeys(t, "idp.test",
		map[string]any{"kty": "oct", "kid": "sym", "k": "c2VjcmV0"},                      // unsupported kty
		map[string]any{"kty": "EC", "kid": "ec-x", "crv": "P-999", "x": "AA", "y": "AA"}, // unsupported crv
		map[string]any{"kty": "OKP", "kid": "x25519", "crv": "X25519", "x": "AA"},        // unsupported OKP curve
		map[string]any{"kty": "RSA", "kid": "rsa-bad", "n": "!!!", "e": "AQAB"},          // malformed material
		map[string]any{"kty": 42, "kid": "typed-wrong"},                                  // malformed field types
		map[string]any{"kty": "OKP", "kid": "enc", "use": "enc", "crv": "Ed25519", "x": "AA"},
		edToJWK("good", good.pub),
	)
	auth, err := jwt.NewAuthenticator(
		jwt.WithJWKSURL("https://idp.test/jwks"),
		jwt.WithHTTPClient(&http.Client{Transport: stub}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.RefreshJWKS(t.Context()); err != nil {
		t.Fatalf("mixed JWKS refresh should succeed, got %v", err)
	}
	id, err := auth.Authenticate(t.Context(), bearer(signEd(t, good, "good", jwtlib.MapClaims{"sub": "u1"})))
	if err != nil || id.Subject != "u1" {
		t.Fatalf("valid key in mixed JWKS rejected: id=%+v err=%v", id, err)
	}

	// Zero usable keys while keys were present -> error; invalid JSON -> error; empty set -> ok.
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"all-unusable", `{"keys":[{"kty":"oct","kid":"a"},{"kty":"RSA","kid":"b","n":"","e":""}]}`, true},
		{"invalid-json", `{"keys":[`, true},
		{"empty-set", `{"keys":[]}`, false},
	} {
		s := newJWKSStub()
		s.setRaw("idp.test", http.StatusOK, []byte(tc.body))
		a, err := jwt.NewAuthenticator(jwt.WithJWKSURL("https://idp.test/jwks"), jwt.WithHTTPClient(&http.Client{Transport: s}))
		if err != nil {
			t.Fatal(err)
		}
		err = a.RefreshJWKS(t.Context())
		if tc.wantErr && errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("%s: expected Unavailable, got %v", tc.name, err)
		}
		if !tc.wantErr && err != nil {
			t.Fatalf("%s: expected success, got %v", tc.name, err)
		}
	}
}

func TestJWKSStaleIfErrorAndFailureBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		k1, k2 := newEdKey(t), newEdKey(t)
		const host = "idp.test"
		stub := newJWKSStub()
		stub.setKeys(t, host, edToJWK("k1", k1.pub))
		auth, err := jwt.NewAuthenticator(
			jwt.WithJWKSURL("https://"+host+"/jwks"),
			jwt.WithHTTPClient(&http.Client{Transport: stub}),
			jwt.WithJWKSTTL(time.Minute),
			jwt.WithJWKSFailureBackoff(time.Second, 4*time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		authK1 := func() error {
			_, err := auth.Authenticate(t.Context(), bearer(signEd(t, k1, "k1", jwtlib.MapClaims{"sub": "u1"})))
			return err
		}
		expectFetches := func(step string, want int) {
			t.Helper()
			if got := stub.count(host); got != want {
				t.Fatalf("%s: expected %d JWKS fetches, got %d", step, want, got)
			}
		}

		if err := authK1(); err != nil {
			t.Fatalf("initial auth: %v", err)
		}
		expectFetches("initial", 1)

		// Endpoint goes down and the cache expires: the refresh fails but the stale key is served.
		stub.fail(host)
		time.Sleep(61 * time.Second)
		if err := authK1(); err != nil {
			t.Fatalf("stale-if-error: expected cached key to be used, got %v", err)
		}
		expectFetches("first failure", 2)

		// Inside the 1s backoff window: no new fetch, stale key still served.
		for range 5 {
			if err := authK1(); err != nil {
				t.Fatalf("backoff stale-if-error: %v", err)
			}
		}
		expectFetches("backoff 1s", 2)

		// Unknown kid during backoff on a stale cache: Unavailable, sanitized, no fetch.
		_, err = auth.Authenticate(t.Context(), bearer(signEd(t, k2, "k2", jwtlib.MapClaims{"sub": "u2"})))
		ae := errors.From(err)
		if ae == nil || ae.Code != errors.CodeUnavailable || !ae.Retryable || ae.Cause != nil {
			t.Fatalf("expected sanitized retryable Unavailable, got %#v", err)
		}
		expectFetches("unknown kid in backoff", 2)

		// Backoff doubles: 1s, then 2s, then 4s (cap).
		time.Sleep(time.Second)
		_ = authK1()
		expectFetches("after 1s", 3)
		time.Sleep(time.Second)
		_ = authK1()
		expectFetches("2s backoff not elapsed", 3)
		time.Sleep(time.Second)
		_ = authK1()
		expectFetches("2s backoff elapsed", 4)
		time.Sleep(3 * time.Second)
		_ = authK1()
		expectFetches("4s backoff not elapsed", 4)
		time.Sleep(time.Second)
		_ = authK1()
		expectFetches("4s backoff elapsed", 5)
		time.Sleep(4 * time.Second)
		_ = authK1()
		expectFetches("capped at 4s", 6)

		// Recovery: endpoint returns a rotated set; after backoff the new key is picked up.
		stub.setKeys(t, host, edToJWK("k1", k1.pub), edToJWK("k2", k2.pub))
		time.Sleep(4 * time.Second)
		if _, err := auth.Authenticate(t.Context(), bearer(signEd(t, k2, "k2", jwtlib.MapClaims{"sub": "u2"}))); err != nil {
			t.Fatalf("recovered refresh: %v", err)
		}
		expectFetches("recovered", 7)
		if got := auth.Inspect().(map[string]any)["jwks_refresh_failures"]; got != 0 {
			t.Fatalf("expected failure counter reset, got %v", got)
		}
	})
}

func TestJWKSColdStartFailureIsUnavailableAndBackedOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		k1 := newEdKey(t)
		const host = "idp.test"
		stub := newJWKSStub()
		stub.fail(host)
		auth, err := jwt.NewAuthenticator(
			jwt.WithJWKSURL("https://"+host+"/jwks"),
			jwt.WithHTTPClient(&http.Client{Transport: stub}),
		)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 3 {
			_, err := auth.Authenticate(t.Context(), bearer(signEd(t, k1, "k1", jwtlib.MapClaims{"sub": "u"})))
			ae := errors.From(err)
			if ae == nil || ae.Code != errors.CodeUnavailable || ae.Cause != nil {
				t.Fatalf("call %d: expected sanitized Unavailable, got %v", i, err)
			}
		}
		if got := stub.count(host); got != 1 {
			t.Fatalf("expected a single fetch within default 1s backoff, got %d", got)
		}
	})
}

func TestJWKSUnknownKidRefreshCooldown(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		cooldown time.Duration
		build    func(t *testing.T, stub *jwksStub) (*jwt.Authenticator, error)
	}{
		{"default-10s", 10 * time.Second, func(t *testing.T, stub *jwksStub) (*jwt.Authenticator, error) {
			return jwt.NewAuthenticator(jwt.WithJWKSURL("https://idp.test/jwks"), jwt.WithHTTPClient(&http.Client{Transport: stub}))
		}},
		{"config-30s", 30 * time.Second, func(t *testing.T, stub *jwksStub) (*jwt.Authenticator, error) {
			return jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
				"jwks_url":              "https://idp.test/jwks",
				"jwks_refresh_cooldown": "30s",
			}), jwt.WithHTTPClient(&http.Client{Transport: stub}))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				k1, k2, ghost := newEdKey(t), newEdKey(t), newEdKey(t)
				stub := newJWKSStub()
				stub.setKeys(t, "idp.test", edToJWK("k1", k1.pub))
				auth, err := tc.build(t, stub)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := auth.Authenticate(t.Context(), bearer(signEd(t, k1, "k1", jwtlib.MapClaims{"sub": "u"}))); err != nil {
					t.Fatal(err)
				}
				unknown := func() error {
					_, err := auth.Authenticate(t.Context(), bearer(signEd(t, ghost, "ghost", jwtlib.MapClaims{"sub": "x"})))
					return err
				}
				// Within the cooldown after the initial fetch, unknown kids never hit the endpoint.
				for range 10 {
					if errors.CodeOf(unknown()) != errors.CodeUnauthenticated {
						t.Fatal("expected Unauthenticated for unknown kid")
					}
				}
				if got := stub.count("idp.test"); got != 1 {
					t.Fatalf("expected 1 fetch during cooldown, got %d", got)
				}
				time.Sleep(tc.cooldown - time.Millisecond)
				_ = unknown()
				if got := stub.count("idp.test"); got != 1 {
					t.Fatalf("expected no forced refresh before cooldown elapsed, got %d", got)
				}
				// Key rotation becomes visible once the cooldown elapses.
				stub.setKeys(t, "idp.test", edToJWK("k1", k1.pub), edToJWK("k2", k2.pub))
				time.Sleep(time.Millisecond)
				if _, err := auth.Authenticate(t.Context(), bearer(signEd(t, k2, "k2", jwtlib.MapClaims{"sub": "u2"}))); err != nil {
					t.Fatalf("rotated key after cooldown: %v", err)
				}
				if got := stub.count("idp.test"); got != 2 {
					t.Fatalf("expected forced refresh after cooldown, got %d", got)
				}
			})
		})
	}
}

func TestJWTDelegationForcesAgentPrincipal(t *testing.T) {
	t.Parallel()
	k := newEdKey(t)
	auth, err := jwt.NewAuthenticator(jwt.WithStaticKey("k", k.pub))
	if err != nil {
		t.Fatal(err)
	}
	for name, claims := range map[string]jwtlib.MapClaims{
		"act-with-human-type":        {"sub": "bot", "principal_type": "human", "act": map[string]any{"sub": "alice"}},
		"delegated-by-service-type":  {"sub": "bot", "type": "service", "delegated_by": "alice"},
		"act-without-principal-type": {"sub": "bot", "act": map[string]any{"sub": "alice"}},
	} {
		id, err := auth.Authenticate(t.Context(), bearer(signEd(t, k, "k", claims)))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if id.Type != security.PrincipalAgent || id.DelegatedBy != "alice" {
			t.Fatalf("%s: expected agent delegated by alice, got type=%q delegatedBy=%q", name, id.Type, id.DelegatedBy)
		}
	}
	// Without delegation the explicit type claim is still honored.
	id, err := auth.Authenticate(t.Context(), bearer(signEd(t, k, "k", jwtlib.MapClaims{"sub": "alice", "principal_type": "human"})))
	if err != nil || id.Type != security.PrincipalHuman {
		t.Fatalf("expected human principal, got id=%+v err=%v", id, err)
	}
}

func TestJWTReloadAppliesValidatedSettingsAndClearsJWKSOnURLChange(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		kA, kB := newEdKey(t), newEdKey(t)
		stub := newJWKSStub()
		stub.setKeys(t, "a.test", edToJWK("kA", kA.pub))
		stub.setKeys(t, "b.test", edToJWK("kB", kB.pub))

		auth, err := jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
			"jwks_url":  "https://a.test/jwks",
			"issuer":    "iss-1",
			"audiences": []string{"aud-1"},
		}), jwt.WithHTTPClient(&http.Client{Transport: stub}))
		if err != nil {
			t.Fatal(err)
		}
		tokA := signEd(t, kA, "kA", jwtlib.MapClaims{"sub": "u", "iss": "iss-1", "aud": "aud-1"})
		if _, err := auth.Authenticate(t.Context(), bearer(tokA)); err != nil {
			t.Fatalf("pre-reload auth: %v", err)
		}

		// Invalid reloads are rejected atomically.
		for name, bad := range map[string]map[string]any{
			"empty-algs":         {"allowed_algs": []string{"none"}, "issuer": "iss-bad"},
			"hmac-without-hs":    {"hmac_secret": "s3cret", "issuer": "iss-bad"},
			"bad-duration":       {"leeway": "soon", "issuer": "iss-bad"},
			"negative-cooldown":  {"jwks_refresh_cooldown": "-1s", "issuer": "iss-bad"},
			"wrong-list-element": {"audiences": []any{1, 2}, "issuer": "iss-bad"},
		} {
			if err := auth.Reload(t.Context(), config.NewMapDecoder(bad)); errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("%s: expected InvalidArgument, got %v", name, err)
			}
		}
		if got := auth.Inspect().(map[string]any)["issuer"]; got != "iss-1" {
			t.Fatalf("rejected reload must not change settings, issuer=%v", got)
		}

		// Switch to endpoint B while it is down: keys from A must be dropped, not served stale.
		stub.fail("b.test")
		if err := auth.Reload(t.Context(), config.NewMapDecoder(map[string]any{
			"jwks_url":     "https://b.test/jwks",
			"issuer":       "iss-2",
			"audiences":    []string{"aud-2"},
			"allowed_algs": []string{"EdDSA"},
			"leeway":       "30s",
		})); errors.CodeOf(err) != errors.CodeUnavailable {
			t.Fatalf("expected reload to report the failed initial fetch, got %v", err)
		}
		insp := auth.Inspect().(map[string]any)
		if insp["jwks_cached_kids"] != 0 || insp["jwks_url"] != "https://b.test/jwks" || insp["issuer"] != "iss-2" {
			t.Fatalf("unexpected post-reload state: %+v", insp)
		}
		tokAWithNewClaims := signEd(t, kA, "kA", jwtlib.MapClaims{"sub": "u", "iss": "iss-2", "aud": "aud-2"})
		if _, err := auth.Authenticate(t.Context(), bearer(tokAWithNewClaims)); err == nil {
			t.Fatal("key cached from the old JWKS URL must not verify tokens after URL change")
		}

		// B recovers; new issuer/audience/leeway apply, old audience is replaced (not appended).
		stub.setKeys(t, "b.test", edToJWK("kB", kB.pub))
		time.Sleep(time.Minute)
		expiredWithinLeeway := signEd(t, kB, "kB", jwtlib.MapClaims{
			"sub": "u", "iss": "iss-2", "aud": "aud-2", "exp": time.Now().Add(-10 * time.Second).Unix(),
		})
		if _, err := auth.Authenticate(t.Context(), bearer(expiredWithinLeeway)); err != nil {
			t.Fatalf("token within reloaded leeway rejected: %v", err)
		}
		for name, claims := range map[string]jwtlib.MapClaims{
			"old-issuer":   {"sub": "u", "iss": "iss-1", "aud": "aud-2"},
			"old-audience": {"sub": "u", "iss": "iss-2", "aud": "aud-1"},
		} {
			if _, err := auth.Authenticate(t.Context(), bearer(signEd(t, kB, "kB", claims))); errors.CodeOf(err) != errors.CodeUnauthenticated {
				t.Fatalf("%s: expected Unauthenticated, got %v", name, err)
			}
		}
		if got := stub.count("a.test"); got != 1 {
			t.Fatalf("old endpoint must not be fetched after URL change, got %d fetches", got)
		}
	})
}

func TestJWTHMACSecretRequiresHSAlgorithm(t *testing.T) {
	t.Parallel()
	if _, err := jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{"hmac_secret": "s3cret"})); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for hmac_secret without HS* alg, got %v", err)
	}
	if _, err := jwt.NewAuthenticator(jwt.WithStaticKey("", []byte("s3cret")), jwt.WithAllowedAlgs("RS256")); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for []byte key without HS* alg, got %v", err)
	}
	auth, err := jwt.NewFromConfig(t.Context(), config.NewMapDecoder(map[string]any{
		"hmac_secret":  "s3cret",
		"allowed_algs": []string{"HS256"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodHS256, jwtlib.MapClaims{"sub": "svc", "exp": time.Now().Add(time.Hour).Unix()})
	signed, err := tok.SignedString([]byte("s3cret"))
	if err != nil {
		t.Fatal(err)
	}
	if id, err := auth.Authenticate(t.Context(), bearer(signed)); err != nil || id.Subject != "svc" {
		t.Fatalf("HS256 auth failed: id=%+v err=%v", id, err)
	}
}
