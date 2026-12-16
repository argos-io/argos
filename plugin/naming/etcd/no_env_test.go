package etcd

import (
	"net/http"
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
)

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

	// Descriptor must reject bare integer keepalive_interval.
	desc := Descriptor()
	dec := config.NewMapDecoder(map[string]any{
		"endpoints":          []string{"http://127.0.0.1:2379"},
		"keepalive_interval": 5,
	})
	if _, err := desc.New(t.Context(), dec, nil); errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for bare integer keepalive_interval, got %v", err)
	}
}
