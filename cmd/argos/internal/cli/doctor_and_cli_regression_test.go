package cli_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/argos-io/argos/cmd/argos/internal/cli"
)

func hasDiagCode(diags []cli.Diag, code string) bool {
	for _, d := range diags {
		if d.Code == code {
			return true
		}
	}
	return false
}

func TestCLIValidateMissingFlagValueBeforeJSON(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	// `argos validate --input --json foo.proto` must detect that `--input` is missing
	// its value (rather than pre-stripping `--json` and treating `foo.proto` as `--input`),
	// while still emitting a JSON envelope because `--json` was present.
	code, env := runJSON(t, []string{"validate", "--input", "--json", "foo.proto"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitUsageOrConfig || env.OK || !hasDiagCode(env.Diagnostics, "MISSING_FLAG_VALUE") {
		t.Fatalf("expected ExitUsageOrConfig + MISSING_FLAG_VALUE, got code=%d env=%+v", code, env)
	}

	// Leading `--json` before subcommand and `--json` before `--input` must both succeed.
	protoPath := filepath.Join(tmp, "ok.proto")
	if err := os.WriteFile(protoPath, []byte(`syntax = "proto3"; package p.v1; message M { string id = 1; }`), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"--json", "validate", "--input", protoPath},
		{"validate", "--json", "--input", protoPath},
		{"config", "--json", "schema"},
	} {
		code, env = runJSON(t, args, cli.Options{WorkDir: tmp})
		if code != cli.ExitOK || !env.OK {
			t.Fatalf("args %v failed: code=%d env=%+v", args, code, env)
		}
	}
}

func TestCLIFileNotFoundVsParseErrorAndWriteErrorExitCodes(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	missing := filepath.Join(tmp, "missing.proto")

	// Missing input file -> FILE_NOT_FOUND + ExitUsageOrConfig(2)
	for _, sub := range []string{"validate", "gen", "inspect"} {
		code, env := runJSON(t, []string{sub, "--input", missing, "--json"}, cli.Options{WorkDir: tmp})
		if code != cli.ExitUsageOrConfig || !hasDiagCode(env.Diagnostics, "FILE_NOT_FOUND") {
			t.Fatalf("%s missing file: expected ExitUsageOrConfig(2) + FILE_NOT_FOUND, got code=%d env=%+v", sub, code, env)
		}
	}

	// Syntax error -> PARSE_ERROR + ExitValidation(3)
	broken := filepath.Join(tmp, "broken.proto")
	if err := os.WriteFile(broken, []byte(`syntax = "proto3"; message Broken {`), 0o644); err != nil {
		t.Fatal(err)
	}
	code, env := runJSON(t, []string{"validate", "--input", broken, "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitValidation || !hasDiagCode(env.Diagnostics, "PARSE_ERROR") {
		t.Fatalf("expected ExitValidation(3) + PARSE_ERROR, got code=%d env=%+v", code, env)
	}

	// Output write failure (blocker regular file where directory is required) -> ExitInternal(1)
	validProto := filepath.Join(tmp, "valid.proto")
	if err := os.WriteFile(validProto, []byte(`syntax = "proto3"; package p.v1; message M { string id = 1; }`), 0o644); err != nil {
		t.Fatal(err)
	}
	blockerFile := filepath.Join(tmp, "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("file"), 0o644); err != nil {
		t.Fatal(err)
	}

	code, env = runJSON(t, []string{"gen", "--input", validProto, "--out", filepath.Join(blockerFile, "sub"), "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitInternal {
		t.Fatalf("gen output mkdir failure: expected ExitInternal(1), got code=%d env=%+v", code, env)
	}

	code, env = runJSON(t, []string{"init", "--dir", filepath.Join(blockerFile, "svc"), "--name", "svc", "--json"}, cli.Options{WorkDir: tmp})
	if code != cli.ExitInternal {
		t.Fatalf("init output mkdir failure: expected ExitInternal(1), got code=%d env=%+v", code, env)
	}
}

func TestCLIInitRelativeWorkDirForceAndCompilesAgainstArgos(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("compiles scaffolded projects with the go tool")
	}

	work := t.TempDir()

	// 1. Relative --dir resolves against opts.WorkDir, and refuses overwrite without --force.
	code, env := runJSON(t, []string{"init", "--dir", "rel-flat", "--name", "flatsvc", "--layout", "flat", "--json"}, cli.Options{WorkDir: work})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("relative init flat failed: code=%d env=%+v", code, env)
	}
	flatDir := filepath.Join(work, "rel-flat")
	mainPath := filepath.Join(flatDir, "main.go")
	origMain, err := os.ReadFile(mainPath)
	if err != nil {
		t.Fatalf("expected %s to exist under opts.WorkDir: %v", mainPath, err)
	}

	// Sentinel mutation to verify non-force init does not overwrite existing files.
	sentinel := "// custom user edit\n" + string(origMain)
	if err := os.WriteFile(mainPath, []byte(sentinel), 0o644); err != nil {
		t.Fatal(err)
	}
	code, env = runJSON(t, []string{"init", "--dir", "rel-flat", "--name", "flatsvc", "--layout", "flat", "--json"}, cli.Options{WorkDir: work})
	if code != cli.ExitUsageOrConfig || !hasDiagCode(env.Diagnostics, "FILE_EXISTS") {
		t.Fatalf("expected ExitUsageOrConfig + FILE_EXISTS without --force, got code=%d env=%+v", code, env)
	}
	afterReject, _ := os.ReadFile(mainPath)
	if !strings.HasPrefix(string(afterReject), "// custom user edit\n") {
		t.Fatalf("existing file was modified despite missing --force")
	}

	// With --force, overwrite succeeds.
	code, env = runJSON(t, []string{"init", "--dir", "rel-flat", "--name", "flatsvc", "--layout", "flat", "--force", "--json"}, cli.Options{WorkDir: work})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("init --force failed: code=%d env=%+v", code, env)
	}

	// 2. Also scaffold DDD layout and verify BOTH flat and DDD templates compile cleanly against local Argos!
	code, env = runJSON(t, []string{"init", "--dir", "rel-ddd", "--name", "dddsvc", "--layout", "ddd", "--json"}, cli.Options{WorkDir: work})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("init ddd failed: code=%d env=%+v", code, env)
	}
	dddDir := filepath.Join(work, "rel-ddd")

	repoRoot, err := filepath.Abs("../../../..")
	if err != nil {
		t.Fatal(err)
	}
	replaceBlock := "\nreplace (\n" +
		"\tgithub.com/argos-io/argos/core => " + filepath.Join(repoRoot, "core") + "\n" +
		"\tgithub.com/argos-io/argos/plugin => " + filepath.Join(repoRoot, "plugin") + "\n" +
		"\tgithub.com/argos-io/argos/testing/argostest => " + filepath.Join(repoRoot, "testing", "argostest") + "\n" +
		")\n"

	for _, projDir := range []string{flatDir, dddDir} {
		gmPath := filepath.Join(projDir, "go.mod")
		gmRaw, err := os.ReadFile(gmPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(gmPath, append(gmRaw, []byte(replaceBlock)...), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("go", "build", "-buildvcs=false", "./...")
		cmd.Dir = projDir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("scaffolded project %s failed go build: %v\n%s", projDir, err, out)
		}
	}
}

func TestCLIInspectUsesIsolatedTransportWithCompressionDisabled(t *testing.T) {
	t.Parallel()

	var sawAcceptEncoding atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAcceptEncoding.Store(r.Header.Get("Accept-Encoding"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)

	code, env := runJSON(t, []string{"inspect", "--url", srv.URL, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("inspect --url failed: code=%d env=%+v", code, env)
	}
	if ae, _ := sawAcceptEncoding.Load().(string); ae != "" {
		t.Fatalf("expected isolated http.Transport with DisableCompression=true (empty Accept-Encoding), got %q", ae)
	}
}

func TestCLIDoctorStatefulGoModSyntaxVendorZeroEnvAndTightenedDDD(t *testing.T) {
	t.Parallel()

	// 1. Stateful go.mod parser: comments, replace, exclude, retract must NOT trigger false positives,
	//    and vendor/ + .git/ directories must be skipped during AST walks.
	cleanRoot := t.TempDir()
	for _, dir := range []string{
		filepath.Join(cleanRoot, "schema"),
		filepath.Join(cleanRoot, "vendor", "broken"),
		filepath.Join(cleanRoot, ".git", "hooks"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	trickyGoMod := `module github.com/argos-io/argos/schema

go 1.27

// require evil.com/commented v1.0.0
// google.golang.org/grpc v1.86.0

require (
	"github.com/argos-io/argos/core" v0.0.0 // quoted internal module path
)

replace (
	evil.com/replaced v1.2.3 => ../local
	google.golang.org/grpc v1.86.0 => ../nogrpc
)

exclude (
	connectrpc.com/connect v1.21.1
)

retract [v1.0.0, v1.0.1]
`
	if err := os.WriteFile(filepath.Join(cleanRoot, "schema", "go.mod"), []byte(trickyGoMod), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cleanRoot, "schema", "ok.go"), []byte("package schema\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Broken syntax and forbidden imports inside vendor/ and .git/ must be ignored.
	if err := os.WriteFile(filepath.Join(cleanRoot, "vendor", "broken", "bad.go"), []byte("package broken\nfunc {"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cleanRoot, ".git", "hooks", "bad.go"), []byte("package hooks\nimport _ \"google.golang.org/grpc\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	code, env := runJSON(t, []string{"doctor", "--root", cleanRoot, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("expected cleanRoot with comments/replace/exclude/vendor to pass doctor, got code=%d env=%+v", code, env)
	}

	// 2. Quoted third-party require in stdlib module fails EXTERNAL_DEP_FORBIDDEN,
	//    and cmd/argos allows gopkg.in/yaml.v3 while rejecting any other external dependency.
	badModRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(badModRoot, "schema"), 0o755)
	_ = os.WriteFile(filepath.Join(badModRoot, "schema", "go.mod"), []byte("module github.com/argos-io/argos/schema\n\ngo 1.27\n\nrequire \"gopkg.in/yaml.v3\" v3.0.1\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", badModRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "EXTERNAL_DEP_FORBIDDEN") {
		t.Fatalf("expected EXTERNAL_DEP_FORBIDDEN on quoted require in stdlib module, got code=%d env=%+v", code, env)
	}

	constrainedCliRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(constrainedCliRoot, "cmd", "argos"), 0o755)
	_ = os.WriteFile(filepath.Join(constrainedCliRoot, "cmd", "argos", "go.mod"), []byte("module github.com/argos-io/argos/cmd/argos\n\ngo 1.27\n\nrequire \"gopkg.in/yaml.v3\" v3.0.1\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", constrainedCliRoot, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("expected cmd/argos with only gopkg.in/yaml.v3 to pass constrained gate, got code=%d env=%+v", code, env)
	}
	_ = os.WriteFile(filepath.Join(constrainedCliRoot, "cmd", "argos", "go.mod"), []byte("module github.com/argos-io/argos/cmd/argos\n\ngo 1.27\n\nrequire (\n\t\"gopkg.in/yaml.v3\" v3.0.1\n\t\"evil.com/unallowed\" v1.0.0\n)\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", constrainedCliRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "EXTERNAL_DEP_FORBIDDEN") {
		t.Fatalf("expected cmd/argos with non-yaml external dep to fail constrained gate, got code=%d env=%+v", code, env)
	}

	// 3. Go syntax error in non-vendor Go file fails doctor with GO_SYNTAX_ERROR.
	syntaxRoot := t.TempDir()
	_ = os.WriteFile(filepath.Join(syntaxRoot, "broken.go"), []byte("package p\nfunc broken( {\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", syntaxRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "GO_SYNTAX_ERROR") {
		t.Fatalf("expected GO_SYNTAX_ERROR, got code=%d env=%+v", code, env)
	}

	// 4. Implicit environment variable / DefaultClient / ProxyFromEnvironment AST check:
	//    allowed in *_test.go and test/interop/*, forbidden in production .go files (even with import aliases!).
	envRoot := t.TempDir()
	_ = os.MkdirAll(filepath.Join(envRoot, "test", "interop"), 0o755)
	_ = os.WriteFile(filepath.Join(envRoot, "go.mod"), []byte("module example.com/envtest\n\ngo 1.27\n"), 0o644)
	_ = os.WriteFile(filepath.Join(envRoot, "ok_test.go"), []byte("package p\nimport \"os\"\nvar _ = os.Getenv(\"X\")\n"), 0o644)
	_ = os.WriteFile(filepath.Join(envRoot, "test", "interop", "interop.go"), []byte("package interop\nimport \"net/http\"\nvar _ = http.DefaultClient\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", envRoot, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("expected *_test.go and test/interop env/DefaultClient to pass, got code=%d env=%+v", code, env)
	}

	_ = os.WriteFile(filepath.Join(envRoot, "prod_leak.go"), []byte(`package p
import (
	stdos "os"
	nethttp "net/http"
)
var _ = stdos.LookupEnv
var _ = stdos.ExpandEnv
var _ = nethttp.ProxyFromEnvironment
var _ = nethttp.DefaultClient
var _ = nethttp.DefaultTransport
var _ = nethttp.Get
`), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", envRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "IMPLICIT_ENV_FORBIDDEN") {
		t.Fatalf("expected IMPLICIT_ENV_FORBIDDEN on aliased env/http globals, got code=%d env=%+v", code, env)
	}
	rawDiags, _ := json.Marshal(env.Diagnostics)
	for _, wantSym := range []string{"os.LookupEnv", "os.ExpandEnv", "http.ProxyFromEnvironment", "http.DefaultClient", "http.DefaultTransport", "http.Get"} {
		if !strings.Contains(string(rawDiags), wantSym) {
			t.Fatalf("expected %s in diagnostics: %s", wantSym, rawDiags)
		}
	}

	// 5. Tightened DDD domain check flags net/http and database/sql inside internal/domain.
	dddRoot := t.TempDir()
	_ = os.WriteFile(filepath.Join(dddRoot, "go.mod"), []byte("module example.com/ddd\n\ngo 1.27\n"), 0o644)
	_ = os.MkdirAll(filepath.Join(dddRoot, "internal", "domain", "billing"), 0o755)
	_ = os.WriteFile(filepath.Join(dddRoot, "internal", "domain", "billing", "bad.go"), []byte(`package billing
import (
	_ "database/sql"
	_ "net/http"
)
`), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", dddRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "DDD_DOMAIN_BOUNDARY_VIOLATION") {
		t.Fatalf("expected DDD_DOMAIN_BOUNDARY_VIOLATION for net/http and database/sql, got code=%d env=%+v", code, env)
	}
	if len(env.Diagnostics) < 2 {
		t.Fatalf("expected 2 DDD violations (database/sql and net/http), got %+v", env.Diagnostics)
	}
}

func TestDoctorMissingRootAndEmptyWorkspaceAndWave5Guards(t *testing.T) {
	t.Parallel()
	code, env := runJSON(t, []string{"doctor", "--root", filepath.Join(t.TempDir(), "missing"), "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || env.OK || !hasDiagCode(env.Diagnostics, "INVALID_ROOT") {
		t.Fatalf("code=%d envelope=%+v", code, env)
	}

	emptyRoot := t.TempDir()
	code, env = runJSON(t, []string{"doctor", "--root", emptyRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "EMPTY_WORKSPACE") {
		t.Fatalf("expected EMPTY_WORKSPACE on dir with no go.mod, got code=%d env=%+v", code, env)
	}

	badRoot := t.TempDir()
	_ = os.WriteFile(filepath.Join(badRoot, "go.mod"), []byte("module example.com/bad\n\ngo 1.27\n\nrequire github.com/nats-io/nats-server/v2 v2.10.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(badRoot, "singleton.go"), []byte("package bad\nimport \"sync\"\nvar globalPool = sync.Pool{}\n"), 0o644)
	code, env = runJSON(t, []string{"doctor", "--root", badRoot, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || !hasDiagCode(env.Diagnostics, "BROKER_TEST_DEP_FORBIDDEN") || !hasDiagCode(env.Diagnostics, "RUNTIME_GLOBAL_SINGLETON_FORBIDDEN") {
		t.Fatalf("expected BROKER_TEST_DEP_FORBIDDEN and RUNTIME_GLOBAL_SINGLETON_FORBIDDEN, got code=%d env=%+v", code, env)
	}

	// gen --base path traversal rejected
	genDir := t.TempDir()
	protoPath := filepath.Join(genDir, "ok.proto")
	_ = os.WriteFile(protoPath, []byte(`syntax = "proto3"; package p.v1; message M { string id = 1; }`), 0o644)
	code, env = runJSON(t, []string{"gen", "--input", protoPath, "--base", "../escape", "--json"}, cli.Options{WorkDir: genDir})
	if code != cli.ExitUsageOrConfig || !hasDiagCode(env.Diagnostics, "INVALID_BASE") {
		t.Fatalf("expected INVALID_BASE for ../escape, got code=%d env=%+v", code, env)
	}
}
