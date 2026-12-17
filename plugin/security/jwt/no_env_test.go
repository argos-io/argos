package jwt

import (
	"net/http"
	"net/url"
	"testing"
)

func TestJWTDefaultTransportDisablesEnvProxyAndStopsCleanly(t *testing.T) {
	t.Parallel()

	auth, err := NewAuthenticator(WithJWKSURL("https://idp.example/jwks"))
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	if auth.httpClient == http.DefaultClient {
		t.Fatal("must not use http.DefaultClient")
	}
	tr, ok := auth.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", auth.httpClient.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("expected nil Proxy by default so HTTP_PROXY/HTTPS_PROXY are ignored")
	}
	if err := auth.Stop(t.Context()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	customProxy := func(*http.Request) (*url.URL, error) { return nil, nil }
	withProxy, err := NewAuthenticator(WithJWKSURL("https://idp.example/jwks"), WithProxy(customProxy))
	if err != nil {
		t.Fatalf("NewAuthenticator with proxy: %v", err)
	}
	if withProxy.httpClient.Transport.(*http.Transport).Proxy == nil {
		t.Fatal("expected explicit WithProxy function wired on transport")
	}
	_ = withProxy.Stop(t.Context())
}
