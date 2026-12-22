package etcd

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/naming"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestEtcdDisablesEnvProxyAndRejectsBareDuration(t *testing.T) {
	t.Parallel()

	reg, err := New(WithEndpoints("http://127.0.0.1:2379"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer reg.Stop(t.Context())

	tr, ok := reg.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", reg.client.Transport)
	}
	if tr.Proxy != nil {
		t.Fatalf("expected nil Proxy by default so HTTP_PROXY/HTTPS_PROXY are ignored")
	}
	if tr.ResponseHeaderTimeout != 10*time.Second {
		t.Fatalf("ResponseHeaderTimeout = %v, want 10s", tr.ResponseHeaderTimeout)
	}
	if tr == http.DefaultTransport {
		t.Fatal("must not reference http.DefaultTransport directly")
	}

	// Descriptor must reject bare integer keepalive_interval and mark token/password x-sensitive.
	desc := Descriptor()
	var schema map[string]any
	if err := json.Unmarshal(desc.ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid etcd ConfigSchema: %v", err)
	}
	props := schema["properties"].(map[string]any)
	for _, secret := range []string{"token", "password"} {
		if props[secret].(map[string]any)["x-sensitive"] != true {
			t.Fatalf("expected etcd schema field %q marked x-sensitive", secret)
		}
	}
	dec := config.NewMapDecoder(map[string]any{
		"endpoints":          []string{"http://127.0.0.1:2379"},
		"keepalive_interval": 5,
	})
	if _, err := desc.New(t.Context(), dec, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for bare integer keepalive_interval, got %v", err)
	}

	// Deregister must remove the handle from r.handles so repeated Register/Deregister does not leak.
	hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := `{"ID":"1","TTL":"15"}`
		if r.URL.Path != "/v3/lease/grant" {
			body = `{}`
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(body)),
		}, nil
	})}
	reg2, err := New(WithEndpoints("http://etcd.invalid"), WithHTTPClient(hc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer reg2.Stop(t.Context())
	h, err := reg2.Register(t.Context(), "svc", naming.Endpoint{ID: "1", Address: "127.0.0.1:9000"})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	reg2.mu.Lock()
	nBefore := len(reg2.handles)
	reg2.mu.Unlock()
	if nBefore != 1 {
		t.Fatalf("handles before Deregister = %d, want 1", nBefore)
	}
	if err := h.Deregister(t.Context()); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	reg2.mu.Lock()
	nAfter := len(reg2.handles)
	reg2.mu.Unlock()
	if nAfter != 0 {
		t.Fatalf("handles after Deregister = %d, want 0", nAfter)
	}
}

