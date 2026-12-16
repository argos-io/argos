package yamlconfig_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/argos-io/argos/core/app"
	"github.com/argos-io/argos/core/errors"
	yamlconfig "github.com/argos-io/argos/plugin/config/yaml"
)

func TestYAMLParserRejectsMultiDocument(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"two_mappings":     "a: 1\n---\nb: 2\n",
		"trailing_scalar":  "a: 1\n---\nfoo\n",
		"leading_and_more": "---\na: 1\n---\na: 2\n",
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := yamlconfig.Parser{}.Parse([]byte(in))
			if errors.CodeOf(err) != errors.CodeInvalidArgument {
				t.Fatalf("expected INVALID_ARGUMENT for multi-document input, got %v", err)
			}
		})
	}
}

func TestYAMLParserSingleDocumentForms(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		in   string
		keys int
	}{
		"plain":           {"a: 1\nb: 2\n", 2},
		"explicit_start":  {"---\na: 1\n", 1},
		"explicit_end":    {"a: 1\n...\n", 1},
		"comments_only":   {"# nothing here\n", 0},
		"null_document":   {"---\n", 0},
		"whitespace_only": {"\n\n  \n", 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, err := yamlconfig.Parser{}.Parse([]byte(tc.in))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(out) != tc.keys {
				t.Fatalf("got %d keys (%v), want %d", len(out), out, tc.keys)
			}
		})
	}
}

func TestYAMLParserRejectsOversizedInput(t *testing.T) {
	t.Parallel()
	// A syntactically valid document just over the limit.
	data := make([]byte, 0, yamlconfig.MaxConfigSize+16)
	data = append(data, "k: \""...)
	data = append(data, bytes.Repeat([]byte("x"), yamlconfig.MaxConfigSize)...)
	data = append(data, "\"\n"...)
	_, err := yamlconfig.Parser{}.Parse(data)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected RESOURCE_EXHAUSTED for >16MiB input, got %v", err)
	}
}

func TestYAMLReloadFileRejectsOversizedFileWithoutReadingAll(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "big.yaml")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	// Sparse file: large apparent size without writing 16 MiB of data.
	if err := f.Truncate(yamlconfig.MaxConfigSize + 1); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	a := app.New()
	err = yamlconfig.ReloadFile(t.Context(), a, path)
	if errors.CodeOf(err) != errors.CodeResourceExhausted {
		t.Fatalf("expected RESOURCE_EXHAUSTED for oversized config file, got %v", err)
	}
	if err := yamlconfig.ReloadFile(t.Context(), a, filepath.Join(t.TempDir(), "missing.yaml")); errors.CodeOf(err) != errors.CodeNotFound {
		t.Fatalf("expected NOT_FOUND for missing config file, got %v", err)
	}
}
