package k8s

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/argos-io/argos/core/errors"
)

func TestNewInClusterDefaultsWithoutEnvAndDisablesEnvProxy(t *testing.T) {
	// Not parallel: uses t.Setenv to verify env vars are ignored.
	t.Setenv("KUBERNETES_SERVICE_HOST", "192.0.2.99")
	t.Setenv("KUBERNETES_SERVICE_PORT", "9999")
	t.Setenv("HTTP_PROXY", "http://192.0.2.1:3128")
	t.Setenv("HTTPS_PROXY", "http://192.0.2.1:3128")

	dir := t.TempDir()
	tokPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokPath, []byte("tok"), 0600); err != nil {
		t.Fatal(err)
	}

	reg, err := NewInCluster(WithInClusterPaths(tokPath, filepath.Join(dir, "missing.ca"), filepath.Join(dir, "missing.ns")))
	if err != nil {
		t.Fatalf("NewInCluster: %v", err)
	}
	defer reg.Stop(t.Context())

	if reg.opts.APIServer != DefaultInClusterAPIServer {
		t.Fatalf("APIServer = %q, want %q (must ignore KUBERNETES_SERVICE_HOST/PORT)", reg.opts.APIServer, DefaultInClusterAPIServer)
	}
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
}

func TestK8sRejectsInvalidDNSLabelsAndConfigSchemaSensitive(t *testing.T) {
	t.Parallel()

	for _, badNS := range []string{"BadNS", "-lead", "trail-", "a_b", strings.Repeat("a", 64)} {
		if _, err := New(WithAPIServer("https://k8s.invalid"), WithNamespace(badNS)); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("expected InvalidArgument for namespace %q, got %v", badNS, err)
		}
	}
	reg, err := New(WithAPIServer("https://k8s.invalid"), WithHTTPClient(&http.Client{}))
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Stop(t.Context())
	for _, target := range []string{"BadNS/svc", "default/Bad_Svc", "default/svc,env=prod", "default/" + strings.Repeat("x", 64)} {
		if _, err := reg.Resolve(t.Context(), target); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Resolve(%q) expected InvalidArgument, got %v", target, err)
		}
		if _, err := reg.Watch(t.Context(), target); errors.CodeOf(err) != errors.CodeInvalidArgument {
			t.Fatalf("Watch(%q) expected InvalidArgument, got %v", target, err)
		}
	}

	var schema map[string]any
	if err := json.Unmarshal(Descriptor().ConfigSchema, &schema); err != nil {
		t.Fatalf("invalid k8s ConfigSchema: %v", err)
	}
	props := schema["properties"].(map[string]any)
	for _, secret := range []string{"token", "password"} {
		if props[secret].(map[string]any)["x-sensitive"] != true {
			t.Fatalf("expected k8s schema field %q marked x-sensitive", secret)
		}
	}
}

