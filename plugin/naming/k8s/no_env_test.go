package k8s

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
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
}

