// Package schema provides unified entry points for loading and parsing Argos
// contract schemas from Proto3 (.proto, including multi-file imports and
// google.protobuf.* Well-Known Types) and Draft 2020-12 JSON Schema (.json) files.
package schema

import (
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/argos-io/argos/core/errors"
	jsonschemadsl "github.com/argos-io/argos/schema/dsl/jsonschema"
	protoparser "github.com/argos-io/argos/schema/dsl/proto"
	"github.com/argos-io/argos/schema/ir"
)

// MaxSchemaFileBytes caps schema file reads at 16 MiB to prevent unbounded memory use.
const MaxSchemaFileBytes = 16 << 20

// LoadOptions configures schema file loading and .proto import resolution.
type LoadOptions struct {
	// ImportPaths lists additional root directories searched when resolving .proto
	// imports (equivalent to protoc -I / --import-path). The entry file's directory
	// is always searched first.
	ImportPaths []string
}

// LoadFile loads and parses a .proto or .json schema file from disk.
// Files larger than 16 MiB are rejected with CodeResourceExhausted.
// For .proto inputs, imported .proto files are resolved across filepath.Dir(path)
// followed by opts.ImportPaths, with built-in google/protobuf/*.proto Well-Known
// Types handled virtually.
func LoadFile(path string, opts ...LoadOptions) (*ir.Schema, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New(errors.CodeInvalidArgument, "schema file path cannot be empty")
	}
	cleanPath := filepath.Clean(path)
	if strings.HasSuffix(strings.ToLower(cleanPath), ".json") {
		raw, err := readFileLimited(cleanPath, MaxSchemaFileBytes)
		if err != nil {
			return nil, err
		}
		return jsonschemadsl.Parse(raw)
	}

	var importPaths []string
	for _, o := range opts {
		importPaths = append(importPaths, o.ImportPaths...)
	}
	return protoparser.ParseFile(cleanPath, protoparser.ParseOptions{
		ImportPaths: importPaths,
	})
}

func readFileLimited(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return nil, errors.Wrap(errors.CodeNotFound, fmt.Sprintf("schema file not found: %s", path), err)
		}
		return nil, errors.Wrap(errors.CodeInternal, fmt.Sprintf("read schema file %s", path), err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, errors.Wrap(errors.CodeInternal, fmt.Sprintf("read schema file %s", path), err)
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.Newf(errors.CodeResourceExhausted, "schema file %s exceeds maximum size of %d bytes", path, maxBytes)
	}
	return data, nil
}

// LoadFileWithOptions loads and parses a .proto or .json schema file from disk,
// resolving any .proto imports against filepath.Dir(path) followed by importPaths.
func LoadFileWithOptions(path string, importPaths ...string) (*ir.Schema, error) {
	return LoadFile(path, LoadOptions{ImportPaths: importPaths})
}

// ParseProtoFile loads and parses a .proto file from disk, resolving imports
// across filepath.Dir(path) followed by importPaths.
func ParseProtoFile(path string, importPaths []string) (*ir.Schema, error) {
	return protoparser.ParseFile(path, protoparser.ParseOptions{
		ImportPaths: importPaths,
	})
}
