package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/argos-io/argos/cmd/argos/internal/cli"
	"github.com/argos-io/argos/core/contract"
	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/httpjson"
	httptransport "github.com/argos-io/argos/plugin/transport/http"
)

func runJSON(t *testing.T, args []string, opts cli.Options) (int, cli.Envelope) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := cli.Run(t.Context(), args, &stdout, &stderr, opts)
	var env cli.Envelope
	if err := json.Unmarshal(stdout.Bytes(), &env); err != nil {
		t.Fatalf("failed to parse CLI --json output (exit=%d): %v\nstdout=%s\nstderr=%s",
			code, err, stdout.String(), stderr.String())
	}
	if env.SchemaVersion != "argos.cli/v1" || env.ExitCode != code {
		t.Fatalf("invalid CLI envelope metadata: %+v exit=%d", env, code)
	}
	return code, env
}

func TestCLIAllSubcommandsJSONContract(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()

	// 1. init --json
	code, env := runJSON(t, []string{"init", "--dir", tmp, "--name", "demo-svc", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("init failed: %+v", env)
	}
	protoPath := filepath.Join(tmp, "proto", "demo-svc.proto")

	// 2. validate --json (valid)
	code, env = runJSON(t, []string{"validate", "--input", protoPath, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("validate failed: %+v", env)
	}

	// 3. validate --json (invalid schema -> exit 3)
	badProto := filepath.Join(tmp, "bad.proto")
	_ = os.WriteFile(badProto, []byte(`syntax="proto3"; service S { rpc Bad(Missing) returns (Missing); }`), 0644)
	code, env = runJSON(t, []string{"validate", "--input", badProto, "--json"}, cli.Options{})
	if code != cli.ExitValidation || env.OK || len(env.Diagnostics) == 0 {
		t.Fatalf("expected ExitValidation(3), got code=%d env=%+v", code, env)
	}

	// 4. gen --json & gen --check --json
	genOut := filepath.Join(tmp, "gen")
	code, env = runJSON(t, []string{"gen", "--input", protoPath, "--out", genOut, "--pkg", "demov1", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("gen failed: %+v", env)
	}
	code, env = runJSON(t, []string{"gen", "--input", protoPath, "--out", genOut, "--pkg", "demov1", "--check", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("gen --check failed: %+v", env)
	}

	// Mutate generated file -> gen --check MUST exit 3.
	genGoPath := filepath.Join(genOut, "demo-svc_argos.gen.go")
	_ = os.WriteFile(genGoPath, []byte("// drifted\n"), 0644)
	code, _ = runJSON(t, []string{"gen", "--input", protoPath, "--out", genOut, "--pkg", "demov1", "--check", "--json"}, cli.Options{})
	if code != cli.ExitValidation {
		t.Fatalf("expected ExitValidation(3) on drifted gen --check, got %d", code)
	}

	// 5. inspect --input --json
	code, env = runJSON(t, []string{"inspect", "--input", protoPath, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("inspect failed: %+v", env)
	}

	// 6. config schema --json & config explain --json (verifying redaction & --set override)
	code, env = runJSON(t, []string{"config", "schema", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("config schema failed: %+v", env)
	}
	code, env = runJSON(t, []string{
		"config", "explain", "--set", "server.listen=:9191", "--json",
	}, cli.Options{
		Environ: []string{"ARGOS_SECURITY_API_KEY=plain-secret", "ARGOS_TELEMETRY_LOG_LEVEL=debug"},
	})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("config explain failed: %+v", env)
	}
	rawExplain, _ := json.Marshal(env.Data)
	if strings.Contains(string(rawExplain), "plain-secret") || !strings.Contains(string(rawExplain), "***REDACTED***") {
		t.Fatalf("expected sensitive field redacted in config explain: %s", string(rawExplain))
	}
	if !strings.Contains(string(rawExplain), ":9191") {
		t.Fatalf("expected --set server.listen=:9191 in config explain: %s", string(rawExplain))
	}

	// 7. call --json against live HTTPJSON server
	httpSrv, err := httptransport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer httpSrv.Close(context.Background())

	srv := server.New(
		server.WithTransports(httpSrv),
		server.WithProtocols(httpjson.NewProtocol()),
	)
	type pingReq struct {
		Message string `json:"message"`
	}
	type pingResp struct {
		Reply string `json:"reply"`
	}
	_ = server.RegisterTypedUnary(srv, &contract.Operation{
		Service: "demo.Echo",
		Name:    "Ping",
		Pattern: contract.PatternUnary,
	}, func(_ context.Context, r *pingReq) (*pingResp, error) {
		return &pingResp{Reply: "pong:" + r.Message}, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = srv.Serve(ctx) }()

	code, env = runJSON(t, []string{
		"call", "--protocol", "httpjson", "--addr", httpSrv.Addr(),
		"--service", "demo.Echo", "--method", "Ping",
		"--data", `{"message":"hello-cli"}`, "--json",
	}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("argos call failed: code=%d env=%+v", code, env)
	}
	rawCall, _ := json.Marshal(env.Data)
	if !strings.Contains(string(rawCall), "pong:hello-cli") {
		t.Fatalf("unexpected call response: %s", string(rawCall))
	}

	// 8. doctor --json on real repo root
	repoRoot, err := filepath.Abs("../../../..")
	if err != nil {
		t.Fatal(err)
	}
	code, env = runJSON(t, []string{"doctor", "--root", repoRoot, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("doctor failed: code=%d env=%+v", code, env)
	}
}

func TestCLIInitDDDLayoutAndDoctorDomainBoundaryGate(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()

	// 1. Unsupported --layout rejects with ExitUsageOrConfig
	code, env := runJSON(t, []string{"init", "--dir", tmp, "--layout", "unknown", "--json"}, cli.Options{})
	if code != cli.ExitUsageOrConfig || env.OK {
		t.Fatalf("expected ExitUsageOrConfig on unknown layout, got code=%d env=%+v", code, env)
	}

	// 2. init --layout=ddd creates layered directories & valid proto contract
	code, env = runJSON(t, []string{"init", "--dir", tmp, "--name", "orders", "--layout", "ddd", "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("init --layout=ddd failed: code=%d env=%+v", code, env)
	}
	rawInit, _ := json.Marshal(env.Data)
	if !strings.Contains(string(rawInit), `"layout":"ddd"`) {
		t.Fatalf("expected layout=ddd in output: %s", string(rawInit))
	}

	protoPath := filepath.Join(tmp, "api", "proto", "orders", "v1", "orders.proto")
	code, env = runJSON(t, []string{"validate", "--input", protoPath, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("generated DDD proto validation failed: code=%d env=%+v", code, env)
	}

	// 3. doctor on clean DDD skeleton reports ddd_domain_isolation = pass
	code, env = runJSON(t, []string{"doctor", "--root", tmp, "--json"}, cli.Options{})
	if code != cli.ExitOK || !env.OK {
		t.Fatalf("doctor on clean DDD layout failed: code=%d env=%+v", code, env)
	}
	rawDoc, _ := json.Marshal(env.Data)
	if !strings.Contains(string(rawDoc), `"ddd_domain_isolation":"pass"`) {
		t.Fatalf("expected ddd_domain_isolation=pass in %s", string(rawDoc))
	}

	// 4. Introducing a plugin transport import into internal/domain fails doctor
	badFile := filepath.Join(tmp, "internal", "domain", "orders", "leak.go")
	_ = os.WriteFile(badFile, []byte("package orders\nimport _ \"github.com/argos-io/argos/plugin/transport/http\"\n"), 0644)
	code, env = runJSON(t, []string{"doctor", "--root", tmp, "--json"}, cli.Options{})
	if code != cli.ExitDoctorFailed || env.OK {
		t.Fatalf("expected ExitDoctorFailed on domain boundary violation, got code=%d env=%+v", code, env)
	}
	rawDiag, _ := json.Marshal(env.Diagnostics)
	if !strings.Contains(string(rawDiag), "DDD_DOMAIN_BOUNDARY_VIOLATION") {
		t.Fatalf("expected DDD_DOMAIN_BOUNDARY_VIOLATION diag, got %s", string(rawDiag))
	}
}
