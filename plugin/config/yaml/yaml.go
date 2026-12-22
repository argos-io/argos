// Package yamlconfig implements Argos's single optional external config file
// parser (YAML via gopkg.in/yaml.v3) plus an App hot-reload helper.
package yamlconfig

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/config"
	"github.com/argos-io/argos/core/errors"
	"gopkg.in/yaml.v3"
)

// MaxConfigSize is the largest YAML config document accepted (16 MiB).
// Larger inputs are rejected with RESOURCE_EXHAUSTED before parsing.
const MaxConfigSize = 16 << 20

// maxConfigNodes bounds the total alias-expanded node count visited while
// validating a YAML document so small alias bombs cannot exhaust memory.
const maxConfigNodes = 200_000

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
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if stderrors.Is(err, io.EOF) {
			// Only comments / whitespace.
			return map[string]any{}, nil
		}
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
			WithDomain(errors.DomainFramework)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !stderrors.Is(err, io.EOF) {
		if err != nil {
			return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
				WithDomain(errors.DomainFramework)
		}
		return nil, errors.New(errors.CodeInvalidArgument, "YAML config must contain exactly one document").
			WithDomain(errors.DomainFramework).
			WithRemediation("Remove the extra '---' separated documents or merge them into a single mapping.")
	}
	visited := 0
	if err := checkNodeBudget(&doc, &visited, make(map[*yaml.Node]struct{})); err != nil {
		return nil, err
	}
	var raw any
	if err := doc.Decode(&raw); err != nil {
		return nil, errors.Wrap(errors.CodeInvalidArgument, "failed to parse YAML config", err).
			WithDomain(errors.DomainFramework)
	}
	if raw == nil {
		return map[string]any{}, nil
	}
	norm, err := normalizeValue(raw)
	if err != nil {
		return nil, err
	}
	root, ok := norm.(map[string]any)
	if !ok {
		return nil, errors.New(errors.CodeInvalidArgument, "YAML config root must be a mapping object").
			WithDomain(errors.DomainFramework)
	}
	return root, nil
}

func checkNodeBudget(n *yaml.Node, visited *int, active map[*yaml.Node]struct{}) error {
	if n == nil {
		return nil
	}
	*visited++
	if *visited > maxConfigNodes {
		return errors.Newf(errors.CodeResourceExhausted,
			"YAML config exceeds maximum expanded node budget of %d", maxConfigNodes).
			WithDomain(errors.DomainFramework).
			WithRemediation("Reduce YAML alias expansion or simplify the config document.")
	}
	if n.Kind == yaml.AliasNode {
		if _, seen := active[n]; seen {
			return errors.New(errors.CodeInvalidArgument, "cyclic YAML alias detected").
				WithDomain(errors.DomainFramework)
		}
		active[n] = struct{}{}
		defer delete(active, n)
		return checkNodeBudget(n.Alias, visited, active)
	}
	for _, child := range n.Content {
		if err := checkNodeBudget(child, visited, active); err != nil {
			return err
		}
	}
	return nil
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

func validateScalar(v any) error {
	switch f := v.(type) {
	case float64:
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return errors.Newf(errors.CodeInvalidArgument, "YAML config float value %v must be finite", f).
				WithDomain(errors.DomainFramework)
		}
	case float32:
		f64 := float64(f)
		if math.IsNaN(f64) || math.IsInf(f64, 0) {
			return errors.Newf(errors.CodeInvalidArgument, "YAML config float value %v must be finite", f).
				WithDomain(errors.DomainFramework)
		}
	}
	return nil
}

func normalizeValue(v any) (any, error) {
	switch tv := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			nv, err := normalizeValue(val)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	case map[any]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			if k == nil {
				return nil, errors.New(errors.CodeInvalidArgument, "YAML config mapping key cannot be null").
					WithDomain(errors.DomainFramework)
			}
			if err := validateScalar(k); err != nil {
				return nil, err
			}
			sk := fmt.Sprint(k)
			if _, dup := out[sk]; dup {
				return nil, errors.Newf(errors.CodeInvalidArgument,
					"duplicate YAML config key %q after string normalization", sk).
					WithDomain(errors.DomainFramework)
			}
			nv, err := normalizeValue(val)
			if err != nil {
				return nil, err
			}
			out[sk] = nv
		}
		return out, nil
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			nv, err := normalizeValue(item)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	default:
		if err := validateScalar(v); err != nil {
			return nil, err
		}
		return v, nil
	}
}
