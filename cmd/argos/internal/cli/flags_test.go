package cli_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/cmd/argos/internal/cli"
)

func TestCLIRejectsUnknownFlagsAndArgs(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	cases := []struct {
		name string
		args []string
		code string
	}{
		{"unknown long flag", []string{"validate", "--input", "x.proto", "--bogus", "--json"}, "UNKNOWN_FLAG"},
		{"typo flag", []string{"init", "--dir", tmp, "--nmae", "svc", "--json"}, "UNKNOWN_FLAG"},
		{"single dash", []string{"doctor", "-root", tmp, "--json"}, "UNKNOWN_FLAG"},
		{"positional", []string{"gen", "schema.proto", "--json"}, "UNEXPECTED_ARGUMENT"},
		{"missing value", []string{"validate", "--input", "--json"}, "MISSING_FLAG_VALUE"},
		{"bad bool", []string{"gen", "--input", "x.proto", "--check=maybe", "--json"}, "INVALID_FLAG_VALUE"},
		{"bad timeout", []string{"call", "--addr", "127.0.0.1:1", "--service", "s", "--method", "m", "--timeout", "-1s", "--json"}, "INVALID_FLAG_VALUE"},
		{"config schema extra", []string{"config", "schema", "--x", "--json"}, "UNKNOWN_FLAG"},
		{"config explain unknown", []string{"config", "explain", "--sett", "a=b", "--json"}, "UNKNOWN_FLAG"},
		{"bad json value", []string{"validate", "--json=perhaps"}, "INVALID_FLAG_VALUE"},
	}
	for _, tc := range cases {
		code, env := runJSON(t, tc.args, cli.Options{WorkDir: tmp})
		if code != cli.ExitUsageOrConfig || env.OK || len(env.Diagnostics) == 0 || env.Diagnostics[0].Code != tc.code {
			t.Fatalf("%s: expected usage exit with %s, got code=%d env=%+v", tc.name, tc.code, code, env)
		}
	}

	// Without --json the usage error is still a non-zero exit with stderr text.
	var stdout, stderr bytes.Buffer
	if code := cli.Run(t.Context(), []string{"validate", "--bogus"}, &stdout, &stderr, cli.Options{WorkDir: tmp}); code != cli.ExitUsageOrConfig {
		t.Fatalf("expected usage exit code, got %d", code)
	}
	if !strings.Contains(stderr.String(), "UNKNOWN_FLAG") {
		t.Fatalf("expected UNKNOWN_FLAG on stderr, got %q", stderr.String())
	}
}

func TestCLIJSONFlagExplicitValues(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	code, env := runJSON(t, []string{"config", "schema", "--json=true"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || !env.OK || env.Command != "config schema" {
		t.Fatalf("--json=true must emit envelope: code=%d env=%+v", code, env)
	}

	var stdout, stderr bytes.Buffer
	code = cli.Run(t.Context(), []string{"config", "schema", "--json=false"}, &stdout, &stderr, cli.Options{WorkDir: tmp})
	if code != cli.ExitOK || strings.Contains(stdout.String(), `"schema_version"`) {
		t.Fatalf("--json=false must emit plain output: code=%d out=%s", code, stdout.String())
	}

	// Boolean subcommand flags accept explicit values too.
	code, env = runJSON(t, []string{"init", "--dir", tmp, "--name", "svc", "--json=1"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("init failed: %+v", env)
	}
	proto := filepath.Join(tmp, "proto", "svc.proto")
	genOut := filepath.Join(tmp, "gen")
	if code, env = runJSON(t, []string{"gen", "--input", proto, "--out", genOut, "--pkg", "svcv1", "--check=false", "--json"}, cli.Options{}); code != cli.ExitOK {
		t.Fatalf("gen --check=false must generate: %+v", env)
	}
	if _, err := os.Stat(filepath.Join(genOut, "svc_argos.gen.go")); err != nil {
		t.Fatalf("expected generated file: %v", err)
	}
}

func TestCLIInitRejectsUnsafeNames(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	for _, name := range []string{"../escape", "a/b", `a\b`, "..", "x..y", "1svc", "type", "", "svc.", "has space"} {
		args := []string{"init", "--dir", tmp, "--name=" + name, "--json"}
		code, env := runJSON(t, args, cli.Options{})
		if code != cli.ExitUsageOrConfig || env.OK {
			t.Fatalf("name %q: expected usage error, got code=%d env=%+v", name, code, env)
		}
	}
	code, env := runJSON(t, []string{"init", "--dir", tmp, "--name", "ok", "--module", "example.com/x\nrequire evil v1", "--json"}, cli.Options{})
	if code != cli.ExitUsageOrConfig || env.Diagnostics[0].Code != "INVALID_MODULE" {
		t.Fatalf("expected INVALID_MODULE, got code=%d env=%+v", code, env)
	}
	if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
		t.Fatalf("rejected init must not write files, found %d entries", len(entries))
	}
}

func TestCLIInspectURLStatusHandling(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/introspect/manifest":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"plugins":["a"]}`))
		default:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"forbidden"}`))
		}
	}))
	t.Cleanup(srv.Close)

	code, env := runJSON(t, []string{"inspect", "--url", srv.URL + "/denied", "--json"}, cli.Options{})
	if code != cli.ExitCallError || env.OK || env.Diagnostics[0].Code != "HTTP_STATUS" {
		t.Fatalf("non-2xx must fail: code=%d env=%+v", code, env)
	}
	code, env = runJSON(t, []string{"inspect", "--url", srv.URL + "/introspect/manifest", "--timeout=5s", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("2xx inspect failed: code=%d env=%+v", code, env)
	}
	code, env = runJSON(t, []string{"inspect", "--addr", strings.TrimPrefix(srv.URL, "http://"), "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("inspect --addr failed: code=%d env=%+v", code, env)
	}
}
