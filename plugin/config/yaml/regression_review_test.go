package yamlconfig_test

import (
	"testing"

	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	yaml "github.com/argos-io/argos/plugin/config/yaml"
)

func TestRejectNormalizedPathCollision(t *testing.T) {
	t.Parallel()
	s := config.NewStore()
	err := s.LoadBytes(yaml.Parser{}, []byte("server:\n  Port: 8001\n  port: 8002\n"), "inline")
	if errors.CodeOf(err) != errors.CodeInvalidArgument {
		t.Fatal(err)
	}
}
