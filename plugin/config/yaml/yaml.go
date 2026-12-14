// Package yamlconfig implements Argos's single optional external config file
// parser (YAML via gopkg.in/yaml.v3) plus an App hot-reload helper.
package yamlconfig

import (
	"context"
	"fmt"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"gopkg.in/yaml.v3"
)

// Parser implements config.Parser for YAML configuration documents.
type Parser struct{}

var _ config.Parser = Parser{}

func (Parser) Format() string { return "yaml" }

func (Parser) Parse(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return map[string]any{}, nil
	}
	var raw any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
			WithDomain(errors.DomainFramework)
	}
	if raw == nil {
		return map[string]any{}, nil
	}
	norm := normalizeValue(raw)
	root, ok := norm.(map[string]any)
	if !ok {
		return nil, errors.New(errors.CodeInvalidArgument, "YAML config root must be a mapping object").
			WithDomain(errors.DomainFramework)
	}
	return root, nil
}

// ReloadFile reloads an optional YAML file into a running App container,
// enforcing static-vs-dynamic mutability guards and notifying Reloader plugins
// + atomic FilterChain reconciliation.
func ReloadFile(ctx context.Context, target *app.App, path string) error {
	if target == nil {
		return errors.New(errors.CodeInvalidArgument, "target app cannot be nil")
	}
	return target.Reload(ctx, func(draft *config.Store) error {
		return draft.LoadFile(Parser{}, path)
	})
}

func normalizeValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = normalizeValue(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[fmt.Sprint(k)] = normalizeValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = normalizeValue(item)
		}
		return out
	default:
		return v
	}
}
