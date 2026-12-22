package jwt

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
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
	if !auth.ownsHTTPClient {
		t.Fatal("expected ownsHTTPClient=true for default HTTP client")
	}
	tr, ok := auth.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", auth.httpClient.Transport)
	}
	if tr == http.DefaultTransport {
		t.Fatal("must not reference http.DefaultTransport directly")
	}
	if tr.Proxy != nil {
		t.Fatal("expected nil Proxy by default so HTTP_PROXY/HTTPS_PROXY are ignored")
	}
	if err := auth.Stop(t.Context()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	customClient := &http.Client{}
	withCustom, err := NewAuthenticator(WithJWKSURL("https://idp.example/jwks"), WithHTTPClient(customClient))
	if err != nil {
		t.Fatalf("NewAuthenticator with custom client: %v", err)
	}
	if withCustom.ownsHTTPClient {
		t.Fatal("expected ownsHTTPClient=false for caller-provided HTTP client")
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

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestJWTDetachedJWKSRefreshSurvivesCallerCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var fetchCtxErr error
		var fetches atomic.Int32

		hc := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			fetches.Add(1)
			close(started)
			<-release
			fetchCtxErr = r.Context().Err()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(bytes.NewBufferString(`{"keys":[]}`)),
				Request:    r,
			}, nil
		})}

		auth, err := NewAuthenticator(
			WithJWKSURL("https://idp.test/jwks"),
			WithHTTPClient(hc),
			WithJWKSRefreshCooldown(30*time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}

		// Explicit RefreshJWKS canceled by caller must NOT anchor lastRefreshAt cooldown.
		canceledCtx, cancelNow := context.WithCancel(t.Context())
		cancelNow()
		hcCancel := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			return nil, r.Context().Err()
		})}
		authCancel, err := NewAuthenticator(
			WithJWKSURL("https://idp.test/jwks"),
			WithHTTPClient(hcCancel),
			WithJWKSRefreshCooldown(30*time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := authCancel.RefreshJWKS(canceledCtx); err == nil {
			t.Fatal("expected error from canceled RefreshJWKS")
		}
		authCancel.mu.RLock()
		lastAnchor := authCancel.lastRefreshAt
		authCancel.mu.RUnlock()
		if !lastAnchor.IsZero() {
			t.Fatalf("caller-canceled RefreshJWKS must not anchor lastRefreshAt, got %v", lastAnchor)
		}

		ctx1, cancel1 := context.WithCancel(t.Context())
		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)

		go func() {
			_, err := auth.lookupVerificationKey(ctx1, "missing", "EdDSA")
			err1Ch <- err
		}()
		<-started
		// Second caller joins the same in-flight refresh.
		go func() {
			_, err := auth.lookupVerificationKey(t.Context(), "missing", "EdDSA")
			err2Ch <- err
		}()
		synctest.Wait()

		// Cancel caller 1 while fetch is still in flight; fetch must NOT cancel.
		cancel1()
		<-err1Ch
		close(release)
		<-err2Ch

		if fetchCtxErr != nil {
			t.Fatalf("shared JWKS fetch context was canceled by first caller: %v", fetchCtxErr)
		}
		if fetches.Load() != 1 {
			t.Fatalf("expected coalesced single fetch, got %d", fetches.Load())
		}
	})
}
