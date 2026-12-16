// Package yamlconfig implements Argos's single optional external config file
// parser (YAML via gopkg.in/yaml.v3) plus an App hot-reload helper.
package yamlconfig

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"os"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"gopkg.in/yaml.v3"
)

// MaxConfigSize is the largest YAML config document accepted (16 MiB).
// Larger inputs are rejected with RESOURCE_EXHAUSTED before parsing.
const MaxConfigSize = 16 << 20

// Parser implements config.Parser for YAML configuration documents.
//
// Exactly one YAML document is accepted; multi-document streams ("---"
// separated) are rejected with INVALID_ARGUMENT rather than silently
// ignoring every document after the first.
type Parser struct{}

var _ config.Parser = Parser{}

func (Parser) Format() string { return "yaml" }

func (Parser) Parse(data []byte) (map[string]any, error) {
	if len(data) > MaxConfigSize {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"YAML config is %d bytes, exceeding the %d byte limit", len(data), MaxConfigSize).
			WithDomain(errors.DomainFramework).
			WithRemediation("Split or trim the config file; Argos accepts YAML config files up to 16 MiB.")
	}
	if len(data) == 0 {
		return map[string]any{}, nil
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var raw any
	if err := dec.Decode(&raw); err != nil {
		if stderrors.Is(err, io.EOF) {
			// Only comments / whitespace.
			return map[string]any{}, nil
		}
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
			WithDomain(errors.DomainFramework)
	}
	var extra any
	if err := dec.Decode(&extra); !stderrors.Is(err, io.EOF) {
		if err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
				WithDomain(errors.DomainFramework)
		}
		return nil, errors.New(errors.CodeInvalidArgument, "YAML config must contain exactly one document").
			WithDomain(errors.DomainFramework).
			WithRemediation("Remove the extra '---' separated documents or merge them into a single mapping.")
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
// + atomic FilterChain reconciliation. The file is read with a MaxConfigSize
// bound so an oversized file cannot exhaust memory.
func ReloadFile(ctx context.Context, target *app.App, path string) error {
	if target == nil {
		return errors.New(errors.CodeInvalidArgument, "target app cannot be nil")
	}
	data, err := readFileLimited(path, MaxConfigSize)
	if err != nil {
		return err
	}
	return target.Reload(ctx, func(draft *config.Store) error {
		return draft.LoadBytes(Parser{}, data, path)
	})
}

// readFileLimited reads at most limit bytes from path, returning
// RESOURCE_EXHAUSTED if the file is larger.
func readFileLimited(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.Wrap(errors.CodeNotFound, fmt.Sprintf("unable to read config file %q", path), err).
			WithRemediation("Omit --config to run with zero-config defaults and --set flags, or supply a readable YAML path.")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, fmt.Sprintf("unable to read config file %q", path), err)
	}
	if int64(len(data)) > limit {
		return nil, errors.Newf(errors.CodeResourceExhausted,
			"config file %q exceeds the %d byte limit", path, limit).
			WithDomain(errors.DomainFramework)
	}
	return data, nil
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
