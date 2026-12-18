package timeout_test

import (
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/plugin/governance/timeout"
)

func TestDescriptorEnablesDynamicTimeout(t *testing.T) {
	t.Parallel()
	a := app.New(app.WithPluginDescriptors(timeout.Descriptor()))
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(t.Context())
	err := a.Reload(t.Context(), func(d *config.Store) error { d.SetOverride("interceptor.timeout.default_timeout", "2s"); return nil })
	if err != nil {
		t.Fatal(err)
	}
}
